//! Whole records of several columns: the stream that reads them in batches, the Arrow arrays that
//! hold them, and the filters that leave out row groups and pages.
//!
//! Streams batches of whole root records over selected top-level fields.
//!
//! A `RecordBatchReader` reads row groups in order. Each selected leaf has a
//! `PageReader` whose batch is a window of its decoded entries, and the leaves
//! are aligned on root records. A batch takes the records that are complete in
//! every leaf's window. Windows grow across page boundaries as a batch needs
//! them, so a batch is not cut where one leaf's page ends. A flat leaf is
//! returned as a borrowed range of its window. A repeated leaf's records are
//! copied into a per-leaf output batch that the stream reuses. A record that
//! does not fit the batch stays in its window for the next one, so records are
//! never split across batches.
//!
//! The batch and its views are valid until the next `next`, `rewind`, or
//! `deinit`. The stream borrows the reader, which must outlive it. Its batches
//! and the windows that exported arrays adopt use the allocator given to
//! `init`; page bytes, decode scratch, and codec state use the reader's `gpa`.
//! Limits: `max_rows` and `max_output_bytes` bound
//! each batch (output counted per level entry and value slot), `max_decode_bytes`
//! is one budget for every leaf's windows, pages, and scratch, and the stored
//! page and header limits apply to each leaf. A window holds about one batch of
//! decoded values, so memory follows the batch rather than the page size.
//!
//! `nextArray` and `nextArrow` return the same batch as an owned Arrow struct
//! array, one child per selected field. The schema plan is built on first use,
//! so callers that only read Parquet do not pay for it.
//!
//! With a `filter`, the stream reads only the row ranges that may match it
//! (see `Term`). A row group whose statistics rule out the filter is
//! not read, and a page whose index entry rules it out is not read in any
//! selected leaf. The stream still returns every row of the ranges it reads,
//! so a batch may hold rows that do not match. Each range starts at its first
//! row in every leaf: a leaf seeks to the page holding that row, and drops the
//! rows of that page before it.
//!
//! Builds Arrow struct arrays from leaf batches and their levels.
//!
//! A `Plan` holds the schema tree of the selected top-level fields and the
//! leaf ranges that `assemble` reads. `assemble` builds one struct array over
//! `rows` root records. The descriptors and the buffers that are built here
//! live in one allocation, the block. The root descriptor's `release` frees the
//! block after the last descriptor of the tree is released, so the array does
//! not refer to the `Plan`, the reader, or the batches it was built from.
//!
//! A flat leaf with a value layout that Arrow shares (booleans, byte arrays,
//! and fixed-width values that need no conversion) is adopted: the array takes
//! the leaf's own decoded batch, which the caller hands over, and points at its
//! first `rows` entries. Nothing is copied, and the batch is released with the
//! array. Other flat leaves are copied by column: their validity bits, values,
//! and offsets move as runs, and their definition levels give the validity of
//! structs above them. A field with repeated nodes is rebuilt one record at a
//! time from its definition and repetition levels: standard structs, three-level
//! lists, and maps, with null parents, empty containers, and nullable elements.
//! Unsupported annotations fail with a named error.
//!
//! Storage of assembled record arrays: the block that holds one array's
//! descriptors and adopted batches, its shared owner, and the pool a stream
//! recycles blocks and batches through.
//!
//! Conversions from Parquet physical values to the values their logical
//! annotations describe.
//!
//! The reader returns physical values; these functions interpret one value
//! at a time and reject values outside the destination's range instead of
//! clamping them.
//!
//! Predicates over columns with one value per row, and the rules that decide whether a
//! row group or a page can hold a row that matches them.
//!
//! A predicate is a conjunction of terms. A term compares one column with one
//! or two literal values, or tests nullness. The rules only ever rule rows
//! out: a row group or page is skipped when its statistics or page index show
//! that no row in it can match. Missing, malformed, or unordered statistics
//! never skip anything, and a row is never tested here, so the stream returns
//! a superset of the matching rows.
//!
//! Literals are physical values. An integer literal is compared exactly with
//! the column's integers, and a byte literal in unsigned byte order. Decimals
//! stored as bytes are not ordered that way, so they are not supported. A float
//! literal keeps the rows of a FLOAT column that match it in DOUBLE, and those
//! that match it once it is rounded to FLOAT: query engines do one or the other.
//!
//! Bounds are used as bounds. A truncated bound is inexact but still a bound:
//! the writer keeps a prefix of the minimum and increments the last byte of a
//! truncated maximum. NaN rows never match a non-NaN literal, and a NaN bound
//! never prunes by itself. Under IEEE 754 total order, a NaN minimum and maximum
//! mean every non-null value is NaN, so the span can be skipped.

const std = @import("std");

const arrow = @import("arrow.zig");
const bits = @import("bits.zig");
const codec = @import("codec.zig");
const compat = @import("compat.zig");
const decode = @import("decode.zig");
const memory = @import("memory.zig");
const metadata = @import("metadata.zig");
const reader_mod = @import("reader.zig");

// --- Record batches ---

const ColumnChunk = reader_mod.ColumnChunk;
const PageReader = decode.PageReader;

/// Most entries one step adds to a leaf's window. Bounds how far a window
/// overshoots the batch when the batch is cut by the output limit.
const max_step = 8192;

/// Entries a step adds to an empty window, before the window has a record cost to go by.
const first_step = 256;

/// The rows of one row group from `start` to `end`, which is not included.
pub const RowRange = struct { group: usize, start: u64, end: u64 };

pub const RecordBatchReaderOptions = struct {
    /// Top-level field indices in output order. Empty selects every field.
    fields: []const usize = &.{},
    /// Leaf columns to read in place of whole fields, by their index in the file
    /// (`Reader.findColumn`): only one of `fields` and `columns` may be set. The batch has
    /// the top-level fields these columns lie in, in the order they are first listed, and a
    /// struct or a list in them holds only the listed columns.
    columns: []const usize = &.{},
    /// Top-level flat BYTE_ARRAY fields exported as dictionary arrays with int32
    /// indices. Each must be selected. Empty keeps every field as plain values.
    dictionary_fields: []const usize = &.{},
    /// Top-level flat BYTE_ARRAY fields exported as binary or utf-8 view arrays
    /// (`vz` and `vu`). Each must be selected and must not be a dictionary field.
    /// Empty keeps every field as plain values.
    view_fields: []const usize = &.{},
    /// Row groups in order. Null selects every row group.
    row_groups: ?[]const usize = null,
    /// Rows in order, in place of `row_groups`: only one of the two may be set. A page
    /// index lets each range start at the page that holds its first row.
    /// `RecordBatchReader.selectRows` moves an open stream to other rows.
    rows: ?[]const RowRange = null,
    /// Fills a batch from as many of the ranges in a row group as fit, where each range has
    /// batches of its own otherwise. Rows that lie scattered then come in full batches. The
    /// ranges are those of `rows`, as long as they follow each other in the group, and those
    /// that `filter` leaves.
    gather: bool = false,
    /// Conditions on columns with one value per row, combined with AND. Rows outside
    /// the ranges that may match are not read; the rows that are read are
    /// returned unfiltered. Byte literals are borrowed until the stream is destroyed.
    filter: []const Term = &.{},
    /// Exports byte-array fields and lists with 64-bit offsets (`U`, `Z`, and `+L`)
    /// instead of 32-bit ones. Dictionary and view arrays keep their layouts, and
    /// maps keep 32-bit offsets. The Arrow arrays take 4 more bytes per offset than
    /// `max_output_bytes` charges; the offsets of one leaf in one batch still
    /// fit 32 bits while they are assembled.
    large_offsets: bool = false,
    /// Root records in one batch.
    max_rows: usize = 65_536,
    /// Logical output bytes of one batch. Each level entry costs 4 bytes, and each
    /// value slot its width plus one validity byte; a byte-array slot costs its
    /// length in place of the width. Each byte-array leaf also costs 4 bytes per batch.
    max_output_bytes: usize = 8 * 1024 * 1024,
    /// Compressed bytes of one stored page, per selected leaf.
    max_stored_page_bytes: usize = 64 * 1024 * 1024,
    /// One page header, per selected leaf. The buffer grows to what the longest
    /// header takes.
    max_header_bytes: usize = 16 * 1024 * 1024,
    /// Decoded windows, pages, scratch, dictionaries, and codec state of all
    /// selected leaves together. Null allows `default_decode_base_bytes` plus
    /// `default_decode_leaf_bytes` for each selected leaf.
    max_decode_bytes: ?usize = null,
};

/// Default decode budget: a base for one page at the default page limit, plus
/// a share for each selected leaf's other pages, dictionary, and window. See
/// wiki/Memory-and-Limits.md.
const default_decode_base_bytes = 64 * 1024 * 1024;
const default_decode_leaf_bytes = 4 * 1024 * 1024;

pub const Error = decode.ReadError || AssembleError || metadata.Error || PredicateError || error{ InvalidOptions, OutputTooLarge, CursorFailed, IndexTooLarge, RowOutOfRange };

/// The error of an index parse: `IndexTooLarge` when its parsed form went past
/// the index budget, and the parser's own error otherwise.
fn indexError(err: metadata.Error, budget: *const memory.Budget) Error {
    return if (err == error.OutOfMemory and budget.denied) error.IndexTooLarge else err;
}

/// Checks that every page of an OffsetIndex starts inside its chunk, `[start,
/// declared)`, and that the first rows rise from zero within `rows`. A page
/// outside its chunk would decode another chunk's bytes.
fn checkLocations(locations: []const metadata.PageLocation, start: u64, declared: u64, rows: u64) Error!void {
    const low: i64 = std.math.cast(i64, start) orelse return error.InvalidMetadata;
    const high: i64 = std.math.cast(i64, declared) orelse return error.InvalidMetadata;
    const last_row: i64 = std.math.cast(i64, rows) orelse return error.InvalidMetadata;
    var previous_row: i64 = 0;
    for (locations) |location| {
        if (location.offset < low or location.offset >= high) return error.InvalidMetadata;
        if (location.first_row < previous_row or location.first_row > last_row) return error.InvalidMetadata;
        previous_row = location.first_row;
    }
}

/// Output bytes of one byte-array slot beyond its plain charge: a view is 16
/// bytes, which replaces the 4-byte offset that a plain slot costs.
const view_extra_cost = arrow.view_bytes - 4;

/// One batch of whole root records. Every column has `rows` rows.
pub const RecordBatch = struct {
    rows: usize = 0,
    /// One view per selected leaf, in output order. For a flat leaf the view
    /// is a row range. For a repeated leaf, `len` is `rows` and the view's
    /// batch holds the level entries and values of those records; read it
    /// through `view.batch`, whose `rowCount()` equals `rows`.
    columns: []const reader_mod.ColumnView = &.{},
};

const Limits = struct {
    max_rows: usize,
    max_output_bytes: usize,
    max_stored_page_bytes: usize,
    max_header_bytes: usize,
    max_decode_bytes: usize,
};

const Leaf = struct {
    column: usize,
    pages: PageReader,
    /// First entry and value slot of `pages.batch` that no returned batch
    /// has taken. Entries before them are dropped before the window is filled again.
    entry: usize = 0,
    slot: usize = 0,
    /// First entry and value slot of the batch being returned, which ends at `entry` and
    /// `slot`. They stay in the window until it is filled again.
    batch_entry: usize = 0,
    batch_slot: usize = 0,
    /// Whether the batch's records are copied into `out`, so that they start at its front.
    copied: bool = false,
    out: ColumnChunk = .{},
    /// The leaf is exported as a view array, whose views cost more than offsets.
    view: bool = false,
    /// Capacity of the window that the last Arrow batch took, until the next batch
    /// starts and `renewWindows` gives the leaf as much again.
    taken: ?Capacity = null,
    /// Span of the first records of a repeated leaf's window, extended record by
    /// record as the batch grows; see `spanOf`.
    cursor: Cursor = .{},
    /// The cursor one record further, set while a batch tries that record.
    next: Cursor = .{},
    /// Entries of the window that `completeRecords` has counted, and the record
    /// starts among them. Relative to `entry`, and reset when `entry` moves.
    scanned: usize = 0,
    starts: usize = 0,
    /// OffsetIndex of the chunk in `locations_group`, read when a range seeks into it.
    locations: []metadata.PageLocation = &.{},
    locations_group: ?usize = null,
    /// How far a segment that is not a whole row group is read: the row of the group that
    /// starts next, the first range of the segment that does not end before it, whether a row
    /// was started since the chunk or the page was, and whether the last one started is kept.
    row: u64 = 0,
    range: usize = 0,
    started: bool = false,
    keeps: bool = false,

    fn deinit(leaf: *Leaf, allocator: std.mem.Allocator) void {
        leaf.pages.deinit();
        leaf.out.deinit(allocator);
        if (leaf.locations.len > 0) allocator.free(leaf.locations);
        leaf.* = undefined;
    }
};

/// The capacity of each buffer of a leaf's window that an Arrow array takes, in elements.
const Capacity = struct {
    validity_bits: usize,
    value_bytes: usize,
    offsets: usize,
    bytes: usize,

    fn of(batch: *const ColumnChunk) Capacity {
        return .{
            .validity_bits = batch.validity_bits.capacity,
            .value_bytes = batch.value_bytes.capacity,
            .offsets = batch.offsets.capacity,
            .bytes = batch.bytes.capacity,
        };
    }
};

const Fit = struct { records: usize, cost: usize };

const RecordSpan = struct { entries: usize, slots: usize, cost: usize };

/// The entries and slots of the first `records` records of a repeated leaf.
const Cursor = struct { records: usize = 0, entries: usize = 0, slots: usize = 0 };

pub const RecordBatchReader = struct {
    allocator: std.mem.Allocator,
    reader: *const reader_mod.Reader,
    limits: Limits,
    leaves: []Leaf,
    /// Codec state (the libzstd, libdeflate, and libbrotlidec decoders) shared by every leaf. Each
    /// page is an independent frame, and the stream decodes one page at a time.
    codec_scratch: codec.Scratch = .{},
    /// Index, level, and bitmap buffers that one decode call fills and drops.
    /// Leaves decode in turn, so the stream holds one set and swaps it into the leaf being filled.
    step: decode.Scratch = .{},
    /// Stored bytes of the pages that a decode call reads and does not keep, shared by the leaves.
    payloads: std.ArrayList(u8) = .empty,
    /// Bytes read from the file past a page header, shared by the leaves.
    ahead: decode.ReadAhead = .{},
    views: []reader_mod.ColumnView,
    /// The selected rows, in order. A whole row group ends at the largest integer.
    selection: std.ArrayList(RowRange),
    /// Index in `selection` of the next rows to find ranges in.
    group_pos: usize = 0,
    /// Whether `leaves` hold a row range that has not been finished.
    loaded: bool = false,
    /// Root records of the loaded range that are neither in a batch nor staged.
    group_remaining: usize = 0,
    /// Whether the loaded range is a whole row group, which the end-of-group checks apply to.
    segment_whole: bool = true,
    /// Filter terms, owned, and the leaf of each term's field.
    filter: []Term,
    filter_columns: []usize,
    /// Row spans of the group `range_group` that may match the filter, and the
    /// index of the next one to read.
    ranges: std.ArrayList(Interval) = .empty,
    range_pos: usize = 0,
    range_group: usize = 0,
    /// The ranges of the loaded segment: one of `ranges`, or all of them with `gather`.
    segment: []const Interval = &.{},
    /// Position of the next batch in the segment: a range, and a row in it.
    segment_range: usize = 0,
    segment_row: u64 = 0,
    gather: bool = false,
    /// The row that every leaf's window continues with after a finished range, or null when
    /// the leaves are elsewhere. A range that starts at it or after it in the same pages
    /// reads on from there.
    at: ?struct { group: usize, row: u64 } = null,
    /// Bytes of a ColumnIndex and of an OffsetIndex, read from a file source one at a time.
    index_bytes: std.ArrayList(u8) = .empty,
    offset_bytes: std.ArrayList(u8) = .empty,
    /// Output bytes that every batch charges for byte-array leaves' first offset.
    base_cost: usize = 0,
    /// Footprint of every leaf, kept current while a batch fills its windows.
    retained: u128 = 0,
    /// Records of the batch being built that every repeated leaf's cursor has walked.
    walked: usize = 0,
    batch: RecordBatch = .{},
    /// The rows of `batch`, see `batchRange`.
    batch_range: RowRange = .{ .group = 0, .start = 0, .end = 0 },
    failed: bool = false,
    /// Top-level fields in output order, owned.
    fields: []usize = &.{},
    /// Which leaf columns of the file are read, owned, or null for all those of `fields`.
    columns: ?[]bool = null,
    /// Top-level fields exported in dictionary form, owned.
    dictionary: []usize = &.{},
    /// Top-level fields exported as view arrays, owned.
    view_fields: []usize = &.{},
    /// Whether the Arrow output uses 64-bit offsets, see `RecordBatchReaderOptions`.
    large_offsets: bool = false,
    /// Window dictionary index of each entry that a compaction or a commit keeps,
    /// by its old index, or unmapped. The leaves take turns, so one buffer serves them all.
    remap: std.ArrayList(u32) = .empty,
    /// Schema plan for the Arrow methods, built on first use.
    plan: ?Plan = null,
    /// Storage of released Arrow batches, reused by the next batch. Created on first use.
    pool: ?*Pool = null,
    /// Windows that the Arrow batch being built adopts, one per adopted leaf
    /// of `plan`. Empty between calls.
    taken: []ColumnChunk = &.{},

    /// Opens the stream and loads the first row group, so a bad chunk fails here.
    pub fn init(allocator: std.mem.Allocator, reader: *const reader_mod.Reader, options: RecordBatchReaderOptions) Error!RecordBatchReader {
        var result = try allocate(allocator, reader, options);
        errdefer result.deinit();
        // The plan checks the dictionary and view fields' types, so a bad option fails here.
        if (result.dictionary.len > 0 or result.view_fields.len > 0) _ = try result.ensurePlan();
        _ = try result.startSegment();
        return result;
    }

    pub fn deinit(stream_reader: *RecordBatchReader) void {
        for (stream_reader.leaves) |*leaf| leaf.deinit(stream_reader.allocator);
        for (stream_reader.taken) |*window| window.deinit(stream_reader.allocator);
        stream_reader.allocator.free(stream_reader.taken);
        stream_reader.codec_scratch.deinit(stream_reader.reader.gpa);
        stream_reader.step.deinit(stream_reader.reader.gpa);
        stream_reader.payloads.deinit(stream_reader.reader.gpa);
        stream_reader.ahead.deinit(stream_reader.reader.gpa);
        stream_reader.allocator.free(stream_reader.leaves);
        stream_reader.allocator.free(stream_reader.views);
        stream_reader.selection.deinit(stream_reader.allocator);
        stream_reader.allocator.free(stream_reader.filter);
        stream_reader.allocator.free(stream_reader.filter_columns);
        stream_reader.ranges.deinit(stream_reader.allocator);
        stream_reader.index_bytes.deinit(stream_reader.reader.gpa);
        stream_reader.offset_bytes.deinit(stream_reader.reader.gpa);
        stream_reader.allocator.free(stream_reader.fields);
        if (stream_reader.columns) |columns| stream_reader.allocator.free(columns);
        stream_reader.allocator.free(stream_reader.dictionary);
        stream_reader.allocator.free(stream_reader.view_fields);
        stream_reader.remap.deinit(stream_reader.allocator);
        if (stream_reader.plan) |*plan| plan.deinit();
        if (stream_reader.pool) |pool| {
            pool.close();
            pool.release();
        }
        stream_reader.* = undefined;
    }

    /// Restarts from the first selected row. Keeps page buffers.
    pub fn rewind(stream_reader: *RecordBatchReader) void {
        if (stream_reader.failed or (stream_reader.loaded and stream_reader.group_remaining > 0)) {
            stream_reader.at = null;
        } else if (stream_reader.loaded) {
            stream_reader.at = .{ .group = stream_reader.range_group, .row = stream_reader.segment[stream_reader.segment.len - 1].end };
        }
        stream_reader.group_pos = 0;
        stream_reader.range_pos = 0;
        stream_reader.ranges.clearRetainingCapacity();
        stream_reader.loaded = false;
        stream_reader.group_remaining = 0;
        stream_reader.failed = false;
    }

    /// Moves the stream to `rows`, in place of the rows it was opened over, and starts there.
    /// Its fields, its filter, and its buffers stay, so reading many places of a file opens
    /// one stream. The ranges are copied. A range outside its row group fails and leaves the
    /// stream as it was. A stream that failed can be used again.
    pub fn selectRows(stream_reader: *RecordBatchReader, rows: []const RowRange) Error!void {
        try checkRows(stream_reader.reader, rows);
        try stream_reader.selection.ensureTotalCapacity(stream_reader.allocator, rows.len);
        stream_reader.selection.clearRetainingCapacity();
        stream_reader.selection.appendSliceAssumeCapacity(rows);
        stream_reader.rewind();
    }

    /// The rows of the file that the last batch from `next`, `nextArray`, or `nextArrow` holds.
    /// With `gather` a batch holds only the selected rows of this range.
    /// A filter skips rows, so counting the rows of the batches does not give them. A program
    /// that finds its rows by a few fields hands their ranges to another stream for the rest.
    pub fn batchRange(stream_reader: *const RecordBatchReader) RowRange {
        return stream_reader.batch_range;
    }

    /// Returns the next batch, or null after the last record of the last group.
    /// The batch is valid until the next call, `rewind`, or `deinit`. After an
    /// error the stream must be rewound or destroyed.
    pub fn next(stream_reader: *RecordBatchReader) Error!?*const RecordBatch {
        if (!try stream_reader.advance()) return null;
        errdefer stream_reader.failed = true;
        const rows = stream_reader.batch.rows;
        for (stream_reader.leaves, stream_reader.views) |*leaf, *view| {
            try copyBatch(stream_reader.allocator, leaf, &stream_reader.remap);
            leaf.out.row_count = rows;
            view.* = if (leaf.copied)
                .{ .batch = &leaf.out, .offset = 0, .len = rows }
            else
                .{ .batch = &leaf.pages.batch, .offset = leaf.batch_slot, .len = rows };
        }
        stream_reader.batch.columns = stream_reader.views;
        return &stream_reader.batch;
    }

    /// Decodes the records of the next batch and sets where they lie in each leaf's window.
    /// Returns false after the last record of the last group.
    fn advance(stream_reader: *RecordBatchReader) Error!bool {
        if (stream_reader.failed) return error.CursorFailed;
        errdefer stream_reader.failed = true;
        for (stream_reader.leaves) |*leaf| {
            leaf.copied = false;
            leaf.out.clear();
            clearTaken(leaf);
        }
        while (stream_reader.group_remaining == 0) {
            if (stream_reader.loaded) try stream_reader.finishGroup();
            if (!try stream_reader.startSegment()) return false;
        }
        try stream_reader.renewWindows();
        stream_reader.totalFootprint();
        stream_reader.limitPool();

        const limit = @min(stream_reader.limits.max_rows, stream_reader.group_remaining);
        const complete = try stream_reader.fillWindows(limit);
        try checkRecordStarts(stream_reader.leaves);
        const fit = try stream_reader.fitRecords(complete, stream_reader.base_cost);
        if (fit.records == 0) return if (complete > 0) error.OutputTooLarge else error.InvalidMetadata;
        for (stream_reader.leaves) |*leaf| try commitRecords(leaf, fit.records);
        stream_reader.batch_range = stream_reader.takeRange(fit.records);
        stream_reader.group_remaining -= fit.records;
        stream_reader.walked = 0;

        stream_reader.batch.rows = fit.records;
        return true;
    }

    /// Returns the next batch as an owned Arrow struct array with one child per
    /// selected field. The array releases independently of the stream and the
    /// reader, and its allocator is the one given to `init`. End of stream is
    /// null. After an error the stream must be rewound or destroyed.
    ///
    /// Leaves are adopted: the array takes the leaf's window, and the stream
    /// keeps only the records the batch did not take. The next batch decodes into
    /// the storage of a released array, so a caller that releases each array before
    /// it asks for the next one keeps one window per leaf alive. A batch of the smaller
    /// part of a window is copied out of it instead, so a batch costs its own rows.
    pub fn nextArray(stream_reader: *RecordBatchReader) Error!?arrow.Array {
        errdefer stream_reader.failed = true;
        if (!try stream_reader.advance()) return null;
        const rows = stream_reader.batch.rows;
        const plan = try stream_reader.ensurePlan();
        if (plan.columns.len != stream_reader.leaves.len) return error.InvalidMetadata;
        for (stream_reader.leaves, plan.columns) |*leaf, *column| {
            column.* = .{ .batch = &leaf.pages.batch, .entry = leaf.batch_entry, .entry_end = leaf.entry, .slot = leaf.batch_slot, .slot_end = leaf.slot };
        }
        const pool = try stream_reader.ensurePool(plan);
        const taken = stream_reader.taken;
        errdefer for (taken) |*window| pool.giveBatch(window);
        // The pool returns the storage given back last first, see `renewWindows`.
        var i = taken.len;
        while (i > 0) {
            i -= 1;
            const index = plan.adopt_leaves[i];
            const leaf = &stream_reader.leaves[index];
            const entries = leaf.entry - leaf.batch_entry;
            const slots = leaf.slot - leaf.batch_slot;
            try stream_reader.takeRecords(index, rows, &taken[i]);
            plan.columns[index] = .{ .batch = &taken[i], .entry = 0, .entry_end = entries, .slot = 0, .slot_end = slots };
        }
        stream_reader.totalFootprint();
        stream_reader.limitPool();
        const array = try assemble(stream_reader.allocator, plan, rows, pool, taken);
        // The levels stay with the stream, whose next window takes as many.
        for (taken, plan.adopt_leaves) |*rest, index| {
            const window = &stream_reader.leaves[index].pages.batch;
            for ([_]*std.ArrayList(u16){ &rest.def_levels, &rest.rep_levels }, [_]*std.ArrayList(u16){ &window.def_levels, &window.rep_levels }) |levels, held| {
                if (levels.capacity <= held.capacity) continue;
                levels.clearRetainingCapacity();
                levels.appendSliceAssumeCapacity(held.items);
                std.mem.swap(std.ArrayList(u16), levels, held);
            }
            rest.deinit(stream_reader.allocator);
            rest.* = .{};
        }
        return array;
    }

    /// Gives `out` the `rows` records of leaf `index` that the last batch holds: the window
    /// itself, or a copy of the records when that copies less than what the window keeps.
    fn takeRecords(stream_reader: *RecordBatchReader, index: usize, rows: usize, out: *ColumnChunk) Error!void {
        const leaf = &stream_reader.leaves[index];
        const window = &leaf.pages.batch;
        if (leaf.batch_entry == 0 and window.len - leaf.entry <= leaf.entry) {
            out.* = try stream_reader.detachWindow(index);
            out.row_count = rows;
            return;
        }
        out.* = stream_reader.pool.?.takeBatch() orelse .{};
        try appendRange(stream_reader.allocator, out, window, leaf.batch_entry, leaf.entry, leaf.batch_slot, leaf.slot, &stream_reader.remap);
        out.row_count = rows;
    }

    /// Moves the window of leaf `index` out for an export, which adopts the
    /// entries that the last batch took. The window continues in a new batch that holds
    /// only the entries after them, so the adopted buffers never change again.
    fn detachWindow(stream_reader: *RecordBatchReader, index: usize) Error!ColumnChunk {
        const leaf = &stream_reader.leaves[index];
        var old = leaf.pages.batch;
        var fresh: ColumnChunk = .{
            .physical_type = old.physical_type,
            .type_length = old.type_length,
            .max_definition_level = old.max_definition_level,
            .max_repetition_level = old.max_repetition_level,
            .element_definition_level = old.element_definition_level,
            .layout = old.layout,
            .dictionary = old.dictionary,
        };
        errdefer fresh.deinit(stream_reader.allocator);
        if (old.len > leaf.entry) try appendRange(stream_reader.allocator, &fresh, &old, leaf.entry, old.len, leaf.slot, old.value_count, &stream_reader.remap);
        fresh.row_count = rowCountOf(&fresh);
        maskPadding(&old, leaf.slot);
        leaf.pages.batch = fresh;
        leaf.entry = 0;
        leaf.slot = 0;
        leaf.taken = .of(&old);
        if (old.dictionary) leaf.pages.scratch.renumberDictionary();
        return old;
    }

    /// Gives every leaf whose window an Arrow batch took a window of the same
    /// capacity, so decoding does not grow it step by step. It takes the storage of
    /// released arrays first. That waits until a batch is about to be decoded, since
    /// the caller releases the last array after it was returned. An array gives its
    /// windows back in leaf order and the pool returns the last one first, so the
    /// leaves are walked backwards and each gets its own storage.
    fn renewWindows(stream_reader: *RecordBatchReader) Error!void {
        const pool = stream_reader.pool orelse return;
        const adopted = (try stream_reader.ensurePlan()).adopt_leaves;
        var i = adopted.len;
        while (i > 0) {
            i -= 1;
            const leaf = &stream_reader.leaves[adopted[i]];
            const capacity = leaf.taken orelse continue;
            var storage = pool.takeBatch() orelse ColumnChunk{};
            defer storage.deinit(stream_reader.allocator);
            inline for (.{ "validity_bits", "value_bytes", "offsets", "bytes" }) |name| {
                try moveInto(stream_reader.allocator, &@field(leaf.pages.batch, name), &@field(storage, name), @field(capacity, name));
            }
            leaf.taken = null;
        }
    }

    /// Lets the pool keep what the decode budget has left beside the leaves' storage.
    fn limitPool(stream_reader: *RecordBatchReader) void {
        const pool = stream_reader.pool orelse return;
        pool.byte_limit = @as(u128, stream_reader.limits.max_decode_bytes) -| stream_reader.retained;
    }

    /// The pool of released storage, created on first use with one batch per adopted leaf.
    fn ensurePool(stream_reader: *RecordBatchReader, plan: *const Plan) error{OutOfMemory}!*Pool {
        if (stream_reader.pool == null) stream_reader.pool = try Pool.create(stream_reader.allocator, plan.adopt_leaves.len);
        return stream_reader.pool.?;
    }

    /// Like `nextArray`, and also returns an owned schema for the array.
    pub fn nextArrow(stream_reader: *RecordBatchReader) Error!?arrow.Export {
        var array = (try stream_reader.nextArray()) orelse return null;
        errdefer if (array.release) |release| release(&array);
        const schema = try stream_reader.arrowSchema();
        return .{ .array = array, .schema = schema };
    }

    /// The struct schema of the selected fields. Each call returns an
    /// independent schema, released by its caller.
    pub fn arrowSchema(stream_reader: *RecordBatchReader) Error!arrow.Schema {
        if (stream_reader.failed) return error.CursorFailed;
        return (try stream_reader.ensurePlan()).exportSchema(stream_reader.allocator);
    }

    fn ensurePlan(stream_reader: *RecordBatchReader) AssembleError!*Plan {
        if (stream_reader.plan == null) {
            var plan = try Plan.init(stream_reader.allocator, stream_reader.reader.metadata.schema, stream_reader.reader.metadata.columns.len, stream_reader.fields, stream_reader.columns, stream_reader.dictionary, stream_reader.view_fields);
            errdefer plan.deinit();
            if (stream_reader.large_offsets) plan.useLargeOffsets();
            const taken = try stream_reader.allocator.alloc(ColumnChunk, plan.adopt_leaves.len);
            @memset(taken, .{});
            stream_reader.taken = taken;
            stream_reader.plan = plan;
        }
        return &stream_reader.plan.?;
    }

    // --- Row groups ---

    /// Starts the next segment: the next range of the current group or, with `gather`, all of
    /// the group's ranges. Returns false when no range is left.
    fn startSegment(stream_reader: *RecordBatchReader) Error!bool {
        while (stream_reader.range_pos == stream_reader.ranges.items.len) {
            if (stream_reader.group_pos == stream_reader.selection.items.len) return false;
            const group = stream_reader.selection.items[stream_reader.group_pos].group;
            try stream_reader.findRanges(group);
            stream_reader.range_group = group;
            stream_reader.range_pos = 0;
        }
        const left = stream_reader.ranges.items[stream_reader.range_pos..];
        stream_reader.segment = if (stream_reader.gather) left else left[0..1];
        stream_reader.range_pos += stream_reader.segment.len;
        try stream_reader.beginSegment();
        return true;
    }

    /// Validates every selected chunk of the segment's group and positions each leaf at the
    /// page that holds the segment's first row, keeping the buffers of the previous segment.
    /// A leaf reads on from the previous segment when this one follows it in the group.
    fn beginSegment(stream_reader: *RecordBatchReader) Error!void {
        const group = stream_reader.range_group;
        const segment = stream_reader.segment;
        const rows = try stream_reader.rowsOf(group);
        const first = segment[0].start;
        const end = segment[segment.len - 1].end;
        const whole = segment.len == 1 and first == 0 and end == rows;
        const at = stream_reader.at;
        stream_reader.at = null;
        const reads_on = !whole and at != null and at.?.group == group and at.?.row <= first;
        for (stream_reader.leaves) |*leaf| {
            leaf.cursor = .{};
            leaf.range = 0;
            leaf.row = 0;
            leaf.started = false;
            leaf.keeps = false;
            if (reads_on) {
                // The window goes on with the row after the previous segment.
                leaf.row = at.?.row;
                leaf.pages.extend(end);
                continue;
            }
            var fresh = try PageReader.init(stream_reader.reader, group, leaf.column);
            fresh.allocator = leaf.pages.allocator;
            fresh.dictionary = leaf.pages.dictionary;
            fresh.scratch = leaf.pages.scratch;
            fresh.batch = leaf.pages.batch;
            fresh.stored = leaf.pages.stored;
            fresh.header_bytes = leaf.pages.header_bytes;
            fresh.held_dictionary = leaf.pages.held_dictionary;
            fresh.rewind();
            leaf.pages = fresh;
            leaf.entry = 0;
            leaf.slot = 0;
            leaf.scanned = 0;
            leaf.starts = 0;
        }
        stream_reader.totalFootprint();
        stream_reader.segment_whole = whole;
        if (!whole) for (stream_reader.leaves, 0..) |*leaf, index| {
            // A leaf with an OffsetIndex starts at the page holding the segment's first row, and
            // one without at the start of its chunk. The rows before the first range are dropped.
            if (reads_on) {
                try sift(leaf, segment, leaf.entry, leaf.slot);
            } else if (try stream_reader.locationsOf(index, group)) |locations| {
                leaf.row = first - try stream_reader.seekLeaf(index, locations, rows, first, end);
            }
        };
        var count: u64 = 0;
        for (segment) |range| count += range.end - range.start;
        stream_reader.walked = 0;
        stream_reader.group_remaining = std.math.cast(usize, count) orelse return error.InvalidMetadata;
        stream_reader.segment_range = 0;
        stream_reader.segment_row = first;
        stream_reader.loaded = true;
    }

    /// Takes the next `count` rows of the segment and returns the range they lie in.
    fn takeRange(stream_reader: *RecordBatchReader, count: usize) RowRange {
        const segment = stream_reader.segment;
        const start = stream_reader.segment_row;
        var end = start;
        var left: u64 = count;
        while (left > 0) {
            const range = segment[stream_reader.segment_range];
            const taken = @min(left, range.end - stream_reader.segment_row);
            left -= taken;
            stream_reader.segment_row += taken;
            end = stream_reader.segment_row;
            if (end == range.end and stream_reader.segment_range + 1 < segment.len) {
                stream_reader.segment_range += 1;
                stream_reader.segment_row = segment[stream_reader.segment_range].start;
            }
        }
        return .{ .group = stream_reader.range_group, .start = start, .end = end };
    }

    /// Checks that every selected chunk ended with its row group, for a
    /// whole-group range. A partial range stops where its rows end, and the
    /// leaves' windows may hold rows after it.
    fn finishGroup(stream_reader: *RecordBatchReader) Error!void {
        if (stream_reader.segment_whole) for (stream_reader.leaves) |*leaf| {
            if (leaf.pages.pending() != 0 or leaf.entry != leaf.pages.batch.len) return error.InvalidMetadata;
        };
        stream_reader.loaded = false;
        stream_reader.at = .{ .group = stream_reader.range_group, .row = stream_reader.segment[stream_reader.segment.len - 1].end };
    }

    fn rowsOf(stream_reader: *const RecordBatchReader, group: usize) Error!u64 {
        const rows = stream_reader.reader.metadata.row_groups[group].num_rows;
        return std.math.cast(u64, rows) orelse error.InvalidMetadata;
    }

    /// Takes the selected ranges of `group` that follow each other, and fills `ranges` with
    /// their spans that may match the filter: all of them when there is no filter, else the
    /// spans that every term allows.
    fn findRanges(stream_reader: *RecordBatchReader, group: usize) Error!void {
        const allocator = stream_reader.allocator;
        stream_reader.ranges.clearRetainingCapacity();
        stream_reader.range_pos = 0;
        const rows = try stream_reader.rowsOf(group);
        if (rows == 0) {
            // No range is read, so each selected chunk must hold no values, as a read of it would require.
            stream_reader.group_pos += 1;
            for (stream_reader.leaves) |leaf| {
                var pages = try decode.PageReader.init(stream_reader.reader, group, leaf.column);
                pages.deinit();
            }
            return;
        }
        for (stream_reader.selection.items[stream_reader.group_pos..]) |selected| {
            if (selected.group != group) break;
            const end = @min(selected.end, rows);
            if (selected.start < end) {
                if (stream_reader.ranges.getLastOrNull()) |last| if (selected.start < last.end) break;
                try stream_reader.ranges.append(allocator, .{ .start = selected.start, .end = end });
            }
            stream_reader.group_pos += 1;
        }
        if (stream_reader.ranges.items.len == 0) return;
        for (stream_reader.filter, stream_reader.filter_columns) |term, column| {
            const spans = try stream_reader.termSpans(group, term, column, rows);
            defer allocator.free(spans);
            const both = try intersect(allocator, stream_reader.ranges.items, spans);
            defer allocator.free(both);
            stream_reader.ranges.clearRetainingCapacity();
            try stream_reader.ranges.appendSlice(allocator, both);
            if (stream_reader.ranges.items.len == 0) return;
        }
    }

    /// The spans of `group` that may match `term` on leaf `column`, from its
    /// statistics and page index. The caller frees the result.
    fn termSpans(stream_reader: *RecordBatchReader, group: usize, term: Term, column: usize, rows: u64) Error![]Interval {
        const allocator = stream_reader.allocator;
        const reader = stream_reader.reader;
        const meta = &reader.metadata;
        const chunk = meta.row_groups[group].columns[column];
        const leaf = meta.columns[column];
        const kind = columnOf(leaf, meta.schema[leaf.node]);
        const order = statsOrder(meta.column_orders, column, leaf.physical_type);
        if (!mayMatch(term.op, kind, boundsOf(chunk.statistics, rows, order))) return allocator.alloc(Interval, 0);
        const index_location = chunk.column_index orelse return wholeGroup(allocator, rows);
        const offset_location = chunk.offset_index orelse return wholeGroup(allocator, rows);
        // The parsed index borrows its bounds from the index bytes, so it lives
        // in an arena and is read before the next index read reuses the buffers.
        var arena = std.heap.ArenaAllocator.init(allocator);
        defer arena.deinit();
        const index_bytes = try reader.indexBytes(&stream_reader.index_bytes, index_location);
        var index_budget: memory.Budget = .{ .used = 0, .limit = reader.options.max_index_bytes };
        var index_charge: memory.BudgetAllocator = .{ .backing = arena.allocator(), .budget = &index_budget };
        const index = metadata.parseColumnIndex(index_charge.allocator(), index_bytes) catch |err| return indexError(err, &index_budget);
        const offset_bytes = try reader.indexBytes(&stream_reader.offset_bytes, offset_location);
        var offset_budget: memory.Budget = .{ .used = 0, .limit = reader.options.max_index_bytes };
        var offset_charge: memory.BudgetAllocator = .{ .backing = arena.allocator(), .budget = &offset_budget };
        const locations = metadata.parseOffsetIndex(offset_charge.allocator(), offset_bytes) catch |err| return indexError(err, &offset_budget);
        if (locations.len == 0 or locations.len != index.null_pages.len) return wholeGroup(allocator, rows);
        return pageRanges(allocator, term.op, kind, rows, locations, index, order);
    }

    /// The OffsetIndex locations of leaf `index` in `group`, read on first use
    /// for the group. Null when the chunk has no OffsetIndex. Every location
    /// must lie inside the chunk and inside the group's rows.
    fn locationsOf(stream_reader: *RecordBatchReader, index: usize, group: usize) Error!?[]const metadata.PageLocation {
        const leaf = &stream_reader.leaves[index];
        const chunk = stream_reader.reader.metadata.row_groups[group].columns[leaf.column];
        const location = chunk.offset_index orelse return null;
        if (leaf.locations_group != group) {
            if (leaf.locations.len > 0) stream_reader.allocator.free(leaf.locations);
            leaf.locations = &.{};
            leaf.locations_group = null;
            const bytes = try stream_reader.reader.indexBytes(&stream_reader.offset_bytes, location);
            var budget: memory.Budget = .{ .used = 0, .limit = stream_reader.reader.options.max_index_bytes };
            var charge: memory.BudgetAllocator = .{ .backing = stream_reader.allocator, .budget = &budget };
            const items = metadata.parseOffsetIndex(charge.allocator(), bytes) catch |err| return indexError(err, &budget);
            errdefer if (items.len > 0) stream_reader.allocator.free(items);
            const span = try stream_reader.reader.chunkSpan(group, leaf.column);
            try checkLocations(items, span.start, span.declared, try stream_reader.rowsOf(group));
            leaf.locations = items;
            leaf.locations_group = group;
            stream_reader.totalFootprint();
        }
        return leaf.locations;
    }

    // --- Windows and records ---

    /// Fills the windows until `limit` records are complete in every leaf, or
    /// until the output limit or the end of the group stops the batch. Returns
    /// the complete records of the batch.
    fn fillWindows(stream_reader: *RecordBatchReader, limit: usize) Error!usize {
        while (true) {
            const complete = completeAll(stream_reader.leaves, limit);
            if (complete == limit) return complete;
            if (complete > 0 and !try stream_reader.fitsComplete(complete)) return complete;
            // Only the leaves that hold the batch back need more entries. The room
            // for a step is the same for every leaf of the round, and the round's
            // appends leave it unchanged, so it is computed once.
            var room: ?usize = null;
            var filled = false;
            for (stream_reader.leaves, 0..) |*leaf, index| {
                if (leaf.pages.pending() == 0 or completeRecords(leaf, limit) != complete) continue;
                if (room == null and complete > 0) room = try stream_reader.stepRoom(complete);
                const want = stepEntries(leaf, limit - complete, complete, room orelse 0);
                try stream_reader.fillLeaf(index, want);
                filled = true;
            }
            if (!filled) return complete;
        }
    }

    /// Whether the first `complete` records fit the batch's output limit.
    fn fitsComplete(stream_reader: *RecordBatchReader, complete: usize) Error!bool {
        if (stream_reader.anyRepeated()) return (try stream_reader.walkFit(complete, stream_reader.base_cost)).records == complete;
        return (try stream_reader.costOf(complete, stream_reader.base_cost)) <= stream_reader.limits.max_output_bytes;
    }

    fn anyRepeated(stream_reader: *const RecordBatchReader) bool {
        for (stream_reader.leaves) |*leaf| if (leaf.pages.batch.max_repetition_level != 0) return true;
        return false;
    }

    /// Rows that still fit in the output limit once the batch has `complete`
    /// records, at the batch's cost per record. Sizing by the whole batch keeps
    /// a cheap leaf from decoding far past the batch's end.
    fn stepRoom(stream_reader: *RecordBatchReader, complete: usize) Error!usize {
        const total = try stream_reader.costOf(complete, stream_reader.base_cost);
        const per_record = @max(1, total / complete);
        return if (total >= stream_reader.limits.max_output_bytes) 0 else (stream_reader.limits.max_output_bytes - total) / per_record;
    }

    /// Adds entries of the segment's rows to the window of leaf `index`: up to `want` of a
    /// whole row group, and about `want` of a segment of ranges, whose other rows are dropped
    /// as soon as they are decoded.
    fn fillLeaf(stream_reader: *RecordBatchReader, index: usize, want: usize) Error!void {
        const leaf = &stream_reader.leaves[index];
        if (leaf.entry > 0) {
            // Until here the entries that batches took stay in the window, since dropping
            // them moves all the others.
            const held = footprint(leaf) + stream_reader.remapBytes();
            try compact(stream_reader.allocator, leaf, &stream_reader.remap);
            stream_reader.retained = stream_reader.retained - held + footprint(leaf) + stream_reader.remapBytes();
        }
        if (stream_reader.segment_whole) {
            _ = try stream_reader.decodeLeaf(index, want);
            return;
        }
        const window = &leaf.pages.batch;
        const enough = window.len + want;
        while (window.len < enough) {
            const step = stepOver(leaf, stream_reader.segment, enough - window.len);
            const from = window.len;
            const slot = window.value_count;
            if (try stream_reader.decodeLeaf(index, step) == 0) return;
            try sift(leaf, stream_reader.segment, from, slot);
        }
    }

    /// Decodes up to `want` more entries into the window of leaf `index`,
    /// within the decode budget that the other leaves' retained buffers leave.
    fn decodeLeaf(stream_reader: *RecordBatchReader, index: usize, want: usize) Error!usize {
        const leaf = &stream_reader.leaves[index];
        const before = footprint(leaf) + stream_reader.step.stepBytes();
        const limits = try stream_reader.enterLeaf(index);
        const result = leaf.pages.fill(limits, want);
        stream_reader.leaveLeaf(index);
        const filled = try result;
        stream_reader.retained = stream_reader.retained - before + footprint(leaf) + stream_reader.step.stepBytes();
        return filled;
    }

    /// Positions leaf `index` at row `row` of `locations` (see `PageReader.seek`)
    /// within the decode budget, and returns the rows to drop.
    fn seekLeaf(stream_reader: *RecordBatchReader, index: usize, locations: []const metadata.PageLocation, rows: u64, row: u64, end: u64) Error!u64 {
        const leaf = &stream_reader.leaves[index];
        const before = footprint(leaf) + stream_reader.step.stepBytes();
        const limits = try stream_reader.enterLeaf(index);
        const result = leaf.pages.seek(limits, locations, rows, row, end);
        stream_reader.leaveLeaf(index);
        const skip = try result;
        stream_reader.retained = stream_reader.retained - before + footprint(leaf) + stream_reader.step.stepBytes();
        return skip;
    }

    /// Attaches the shared decode state to leaf `index` for one decode call and
    /// returns that call's limits. `leaveLeaf` must follow the call.
    fn enterLeaf(stream_reader: *RecordBatchReader, index: usize) Error!decode.Limits {
        const budget = stream_reader.limits.max_decode_bytes;
        const leaf = &stream_reader.leaves[index];
        // The decode call counts this leaf's window and scratch against its own
        // budget, and the shared step buffers once they are swapped in. Every
        // other byte the stream holds comes off the top.
        const own = decode.retainedBytes(&leaf.pages.batch, &leaf.pages.scratch);
        const windows = stream_reader.retained - own - stream_reader.step.stepBytes();
        // Released storage is a cache: it keeps only the budget that every leaf's
        // storage and one batch of decoding room leave over.
        const room: u128 = @as(u128, budget) -| (stream_reader.retained + stream_reader.limits.max_output_bytes);
        if (stream_reader.pool) |pool| pool.trimTo(room);
        const others = windows + stream_reader.poolBytes();
        if (others > budget) return error.DecodeTooLarge;
        // The codec state and the step buffers are attached to this leaf for this
        // call only. Every page is its own frame, and each leaf finishes its
        // entries before the next one decodes, so one set of each serves all leaves.
        // The libraries allocate the codec state, so it is not counted in the decode budget.
        std.mem.swap(codec.Scratch, &leaf.pages.scratch.codec, &stream_reader.codec_scratch);
        leaf.pages.scratch.swapStep(&stream_reader.step);
        return .{
            .max_stored_page_bytes = stream_reader.limits.max_stored_page_bytes,
            .max_header_bytes = stream_reader.limits.max_header_bytes,
            .max_decode_bytes = budget - @as(usize, @intCast(others)),
            .payloads = &stream_reader.payloads,
            .ahead = &stream_reader.ahead,
        };
    }

    fn leaveLeaf(stream_reader: *RecordBatchReader, index: usize) void {
        const leaf = &stream_reader.leaves[index];
        leaf.pages.scratch.swapStep(&stream_reader.step);
        std.mem.swap(codec.Scratch, &leaf.pages.scratch.codec, &stream_reader.codec_scratch);
    }

    /// Bytes of released storage the pool keeps for the next batches. Counted
    /// in the decode budget with the leaves' own buffers.
    fn poolBytes(stream_reader: *const RecordBatchReader) u128 {
        return if (stream_reader.pool) |pool| pool.retainedBytes() else 0;
    }

    /// Bytes the stream holds for one leaf: its window, scratch, the batches
    /// it returns or compacts, and its OffsetIndex locations.
    fn footprint(leaf: *const Leaf) u128 {
        return decode.retainedBytes(&leaf.pages.batch, &leaf.pages.scratch) + decode.batchBytes(&leaf.out) + decode.dictionaryBytes(&leaf.out) + @as(u128, leaf.locations.len) * @sizeOf(metadata.PageLocation);
    }

    fn remapBytes(stream_reader: *const RecordBatchReader) u128 {
        return @as(u128, stream_reader.remap.capacity) * @sizeOf(u32);
    }

    /// Recomputes the footprint of every leaf. Called where leaves change in
    /// bulk: when a row group starts and when a batch compacts or returns.
    fn totalFootprint(stream_reader: *RecordBatchReader) void {
        var total: u128 = stream_reader.remapBytes() + stream_reader.step.stepBytes() + stream_reader.index_bytes.capacity + stream_reader.offset_bytes.capacity + @as(u128, stream_reader.ranges.capacity) * @sizeOf(Interval);
        for (stream_reader.leaves) |*leaf| total += footprint(leaf);
        stream_reader.retained = total;
    }

    /// Largest record count in `[0, complete]` whose total output, starting from
    /// `cost`, stays within the batch limit. The cost is monotone in the count.
    fn fitRecords(stream_reader: *RecordBatchReader, complete: usize, cost: usize) Error!Fit {
        if (stream_reader.anyRepeated()) return stream_reader.walkFit(complete, cost);
        var low: usize = 0;
        var high: usize = complete;
        var low_cost = cost;
        while (low < high) {
            const middle = low + (high - low + 1) / 2;
            const total = try stream_reader.costOf(middle, cost);
            if (total <= stream_reader.limits.max_output_bytes) {
                low = middle;
                low_cost = total;
            } else {
                high = middle - 1;
            }
        }
        return .{ .records = low, .cost = low_cost };
    }

    /// Largest count of records in `[walked, complete]` whose output stays within
    /// the batch limit, with the cost of those records. The records already walked
    /// are kept; the walk extends every repeated leaf's cursor to the count it
    /// returns, so `commitRecords` finds the spans in place. When all `complete`
    /// records fit, which is the usual batch, one walk over the window decides it.
    fn walkFit(stream_reader: *RecordBatchReader, complete: usize, cost: usize) Error!Fit {
        const budget = stream_reader.limits.max_output_bytes;
        if (stream_reader.walked > complete) return error.InvalidMetadata;
        var whole = cost;
        for (stream_reader.leaves) |*leaf| {
            if (leaf.pages.batch.max_repetition_level == 0) {
                whole += (try recordSpan(leaf, complete)).cost;
            } else {
                leaf.next = try advanceTo(leaf, leaf.cursor, complete);
                whole += try spanCost(leaf, leaf.next.entries, leaf.next.slots);
            }
        }
        if (whole <= budget) {
            for (stream_reader.leaves) |*leaf| {
                if (leaf.pages.batch.max_repetition_level != 0) leaf.cursor = leaf.next;
            }
            stream_reader.walked = complete;
            return .{ .records = complete, .cost = whole };
        }
        var records = stream_reader.walked;
        var total = try stream_reader.costOf(records, cost);
        while (records < complete) {
            var next_total = cost;
            for (stream_reader.leaves) |*leaf| {
                if (leaf.pages.batch.max_repetition_level == 0) {
                    next_total += (try recordSpan(leaf, records + 1)).cost;
                } else {
                    leaf.next = try stepRecord(leaf, leaf.cursor);
                    next_total += try spanCost(leaf, leaf.next.entries, leaf.next.slots);
                }
            }
            if (next_total > budget) break;
            for (stream_reader.leaves) |*leaf| {
                if (leaf.pages.batch.max_repetition_level != 0) leaf.cursor = leaf.next;
            }
            records += 1;
            total = next_total;
        }
        stream_reader.walked = records;
        return .{ .records = records, .cost = total };
    }

    fn costOf(stream_reader: *RecordBatchReader, records: usize, cost: usize) Error!usize {
        var total = cost;
        for (stream_reader.leaves) |*leaf| total += (try spanOf(leaf, records)).cost;
        return total;
    }

    fn allocate(allocator: std.mem.Allocator, reader: *const reader_mod.Reader, given: RecordBatchReaderOptions) Error!RecordBatchReader {
        var options = given;
        if (options.max_rows == 0 or options.max_output_bytes == 0 or options.max_header_bytes == 0) return error.InvalidOptions;
        const schema = reader.metadata.schema;
        const column_count = reader.metadata.columns.len;
        var leaf_total: usize = column_count;
        if (options.fields.len > 0 and options.columns.len > 0) return error.InvalidOptions;
        const columns: ?[]bool = if (options.columns.len > 0) try markColumns(allocator, options.columns, column_count) else null;
        errdefer if (columns) |marked| allocator.free(marked);
        const column_fields = try fieldsOfColumns(allocator, schema, options.columns);
        defer allocator.free(column_fields);
        if (columns != null) {
            options.fields = column_fields;
            leaf_total = options.columns.len;
        } else if (options.fields.len > 0) {
            leaf_total = 0;
            for (options.fields, 0..) |field, i| {
                for (options.fields[0..i]) |previous| if (previous == field) return error.InvalidOptions;
                leaf_total += (try topLevelLeaves(schema, field)).count;
            }
        }
        const dictionary = try checkDictionaryFields(allocator, reader, options);
        errdefer allocator.free(dictionary);
        const view_fields = try checkViewFields(allocator, reader, options);
        errdefer allocator.free(view_fields);
        const filter = try allocator.dupe(Term, options.filter);
        errdefer allocator.free(filter);
        const filter_columns = try checkFilter(allocator, reader, filter);
        errdefer allocator.free(filter_columns);
        if (options.rows != null and options.row_groups != null) return error.InvalidOptions;
        const group_count = reader.metadata.row_groups.len;
        var selection: std.ArrayList(RowRange) = .empty;
        errdefer selection.deinit(allocator);
        if (options.rows) |rows| {
            try checkRows(reader, rows);
            try selection.appendSlice(allocator, rows);
        } else {
            const count = if (options.row_groups) |list| list.len else group_count;
            try selection.ensureTotalCapacityPrecise(allocator, count);
            for (0..count) |i| {
                const group = if (options.row_groups) |list| list[i] else i;
                if (group >= group_count) return error.RowGroupOutOfRange;
                selection.appendAssumeCapacity(.{ .group = group, .start = 0, .end = std.math.maxInt(u64) });
            }
        }
        const leaves = try allocator.alloc(Leaf, leaf_total);
        errdefer allocator.free(leaves);
        const views = try allocator.alloc(reader_mod.ColumnView, leaf_total);
        errdefer allocator.free(views);
        if (schema.len == 0) return error.InvalidSchema;
        const field_count = if (options.fields.len == 0) @as(usize, schema[0].num_children) else options.fields.len;
        const fields = try allocator.alloc(usize, field_count);
        errdefer allocator.free(fields);
        for (fields, 0..) |*field, i| field.* = if (options.fields.len == 0) i else options.fields[i];
        if (options.fields.len == 0) {
            for (leaves, 0..) |*leaf, column| leaf.* = try newLeaf(allocator, reader, column);
        } else {
            var n: usize = 0;
            for (options.fields) |field| {
                const span = try topLevelLeaves(schema, field);
                for (span.first..span.first + span.count) |column| {
                    if (columns) |marked| if (!marked[column]) continue;
                    leaves[n] = try newLeaf(allocator, reader, column);
                    n += 1;
                }
            }
        }
        for (dictionary) |field| {
            const first = (try topLevelLeaves(schema, field)).first;
            for (leaves) |*leaf| {
                if (leaf.column == first) leaf.pages.dictionary = true;
            }
        }
        for (view_fields) |field| {
            const first = (try topLevelLeaves(schema, field)).first;
            for (leaves) |*leaf| {
                if (leaf.column == first) leaf.view = true;
            }
        }
        var base_cost: usize = 0;
        for (leaves) |leaf| {
            if (reader.metadata.columns[leaf.column].physical_type == .byte_array) base_cost += 4;
        }
        const decode_bytes = options.max_decode_bytes orelse blk: {
            const per_leaf = std.math.mul(usize, leaf_total, default_decode_leaf_bytes) catch std.math.maxInt(usize);
            break :blk default_decode_base_bytes +| per_leaf;
        };
        return .{
            .allocator = allocator,
            .reader = reader,
            .limits = .{
                .max_rows = options.max_rows,
                .max_output_bytes = options.max_output_bytes,
                .max_stored_page_bytes = options.max_stored_page_bytes,
                .max_header_bytes = options.max_header_bytes,
                .max_decode_bytes = decode_bytes,
            },
            .leaves = leaves,
            .views = views,
            .selection = selection,
            .filter = filter,
            .filter_columns = filter_columns,
            .fields = fields,
            .columns = columns,
            .dictionary = dictionary,
            .view_fields = view_fields,
            .large_offsets = options.large_offsets,
            .gather = options.gather,
            .base_cost = base_cost,
        };
    }
};

/// Budget of `readRowGroup` and `readRowGroupFields`, in bytes: the logical
/// output of the group, one stored page, and the decode state are each bounded
/// by it (the decode state by twice it). The group is read as one batch, so
/// a larger group fails rather than being returned in parts.
const group_bytes = 1 << 30;

/// Reads one row group as an Arrow struct array with one child per top-level
/// field, in schema order. The result releases independently of the reader,
/// and `allocator` must outlive it. A group over the group budget fails with
/// `OutputTooLarge`; see `readRowGroupFields`.
pub fn readRowGroup(allocator: std.mem.Allocator, reader: *reader_mod.Reader, group: usize) Error!arrow.Export {
    return readGroup(allocator, reader, group, null, group_bytes);
}

/// Reads one row group with the top-level fields `fields`, in the order given.
/// A field listed twice fails with `InvalidOptions`, and only the leaves of the
/// listed ones are decoded. An empty selection returns the row count with no
/// fields. Schema annotations are validated before projection, including
/// annotations on excluded fields. The group is one batch: when its logical
/// output exceeds the group budget, the call fails with `OutputTooLarge` and
/// returns no part of the group.
pub fn readRowGroupFields(allocator: std.mem.Allocator, reader: *reader_mod.Reader, group: usize, fields: []const usize) Error!arrow.Export {
    for (fields, 0..) |field, i| {
        if (std.mem.indexOfScalar(usize, fields[0..i], field) != null) return error.InvalidOptions;
    }
    return readGroup(allocator, reader, group, fields, group_bytes);
}

/// Reads group `group` as one batch under `budget`. `fields` null selects every
/// field. A group without rows, or an empty selection, has no batch to return.
fn readGroup(allocator: std.mem.Allocator, reader: *reader_mod.Reader, group: usize, fields: ?[]const usize, budget: usize) Error!arrow.Export {
    if (group >= reader.metadata.row_groups.len) return error.RowGroupOutOfRange;
    const rows = std.math.cast(usize, reader.metadata.row_groups[group].num_rows) orelse return error.OffsetOverflow;
    if (rows == 0 or (fields != null and fields.?.len == 0)) return readEmptyGroup(allocator, reader, group, fields);
    const groups = [_]usize{group};
    var records = try RecordBatchReader.init(allocator, reader, .{
        .fields = fields orelse &.{},
        .row_groups = &groups,
        .max_rows = rows,
        .max_output_bytes = budget,
        .max_stored_page_bytes = budget,
        .max_decode_bytes = 2 * budget,
    });
    defer records.deinit();
    var result = (try records.nextArrow()) orelse return error.InvalidMetadata;
    errdefer result.deinit();
    // A batch that stopped at the output limit holds fewer records than the group.
    if (std.math.cast(usize, result.array.length) != rows) return error.OutputTooLarge;
    if (try records.next()) |_| return error.InvalidMetadata;
    return result;
}

/// Builds the struct array of a row group that has no rows or no selected
/// fields, which a record stream does not return. Each selected leaf is read
/// whole; a group without rows has only empty chunks. `selection` null selects
/// every field. The descriptors release independently of the reader.
fn readEmptyGroup(allocator: std.mem.Allocator, reader: *reader_mod.Reader, group: usize, selection: ?[]const usize) Error!arrow.Export {
    if (group >= reader.metadata.row_groups.len) return error.RowGroupOutOfRange;
    var plan = try Plan.init(allocator, reader.metadata.schema, reader.metadata.columns.len, selection, null, &.{}, &.{});
    defer plan.deinit();
    const batches = try allocator.alloc(reader_mod.ColumnChunk, plan.leaf_columns.len);
    @memset(batches, .{});
    defer {
        for (batches) |*batch| batch.deinit(allocator);
        allocator.free(batches);
    }
    for (plan.leaf_columns, batches, plan.columns) |leaf, *batch, *column| {
        batch.* = try reader.readColumn(allocator, group, leaf, .{});
        column.* = .ofBatch(batch);
    }
    const rows = std.math.cast(usize, reader.metadata.row_groups[group].num_rows) orelse return error.OffsetOverflow;
    var array = try assemble(allocator, &plan, rows, null, &.{});
    errdefer if (array.release) |release| release(&array);
    const schema = try plan.exportSchema(allocator);
    return .{ .array = array, .schema = schema };
}

/// Checks that each range lies in the rows of its row group.
fn checkRows(reader: *const reader_mod.Reader, ranges: []const RowRange) Error!void {
    for (ranges) |range| {
        if (range.group >= reader.metadata.row_groups.len) return error.RowGroupOutOfRange;
        const rows = std.math.cast(u64, reader.metadata.row_groups[range.group].num_rows) orelse return error.InvalidMetadata;
        if (range.start > range.end or range.end > rows) return error.RowOutOfRange;
    }
}

/// Checks the filter terms and returns the leaf of each. A leaf must not be repeated, so
/// that its row count and its positions are the row group's.
fn checkFilter(allocator: std.mem.Allocator, reader: *const reader_mod.Reader, terms: []const Term) Error![]usize {
    const columns = try allocator.alloc(usize, terms.len);
    errdefer allocator.free(columns);
    const schema = reader.metadata.schema;
    for (terms, columns) |term, *column| {
        if (schema.len == 0) return error.InvalidSchema;
        if ((term.field == null) == (term.column == null)) return error.InvalidPredicate;
        if (term.field) |field| {
            if (field >= schema[0].num_children) return error.ColumnOutOfRange;
            const span = try topLevelLeaves(schema, field);
            // A nested field has no value to compare, even when it has one leaf.
            if (span.count != 1 or reader.metadata.columns[span.first].path.len != 1) return error.UnsupportedPredicate;
            column.* = span.first;
        } else column.* = term.column.?;
        if (column.* >= reader.metadata.columns.len) return error.ColumnOutOfRange;
        const leaf = reader.metadata.columns[column.*];
        if (leaf.max_repetition_level != 0) return error.UnsupportedPredicate;
        try check(term, columnOf(leaf, schema[leaf.node]));
    }
    return columns;
}

/// The order that the column order of leaf `column` gives its min and max. A
/// file without column orders, an order this reader does not know, and
/// IEEE 754 total order on a leaf that is not a float give `unordered`, so
/// their bounds are never used.
fn statsOrder(orders: []const metadata.ColumnOrder, column: usize, physical: metadata.PhysicalType) Order {
    if (column >= orders.len) return .unordered;
    return switch (orders[column]) {
        .type_defined => .type_defined,
        .ieee_754_total => if (physical == .float or physical == .double) .ieee_754_total else .unordered,
        .int96_timestamp, .unrecognized => .unordered,
    };
}

/// The bounds a chunk's statistics give for `rows` rows.
fn boundsOf(statistics: ?metadata.Statistics, rows: u64, order: Order) Bounds {
    const stats = statistics orelse return .{ .rows = rows, .order = order };
    return .{
        .rows = rows,
        .nulls = if (stats.null_count) |count| countOf(count, rows) else null,
        .min = stats.min_value,
        .max = stats.max_value,
        .order = order,
    };
}

fn wholeGroup(allocator: std.mem.Allocator, rows: u64) Error![]Interval {
    const whole = try allocator.alloc(Interval, 1);
    whole[0] = .{ .start = 0, .end = rows };
    return whole;
}

fn newLeaf(allocator: std.mem.Allocator, reader: *const reader_mod.Reader, column: usize) Error!Leaf {
    if (column >= reader.metadata.columns.len) return error.InvalidMetadata;
    var pages = PageReader.detached(reader, column);
    pages.allocator = allocator;
    return .{ .column = column, .pages = pages };
}

/// Gives `list` at least `capacity` elements of room, by moving its items into
/// `storage` and swapping the two. A list that has the room keeps its buffer.
fn moveInto(allocator: std.mem.Allocator, list: anytype, storage: @TypeOf(list), capacity: usize) Error!void {
    if (list.capacity >= capacity) return;
    storage.clearRetainingCapacity();
    try storage.ensureTotalCapacityPrecise(allocator, @max(storage.capacity, capacity));
    storage.appendSliceAssumeCapacity(list.items);
    std.mem.swap(@TypeOf(list.*), list, storage);
}

/// Clears the bits past `rows` in the last byte of the bitmaps an export reads,
/// so the array holds zeros there, as a copy of the rows would.
fn maskPadding(batch: *ColumnChunk, rows: usize) void {
    const rest = rows % 8;
    if (rest == 0) return;
    const mask: u8 = (@as(u8, 1) << @intCast(rest)) - 1;
    const last = rows / 8;
    if (batch.null_slots != 0 and last < batch.validity_bits.items.len) batch.validity_bits.items[last] &= mask;
    if (batch.physical_type == .boolean and last < batch.value_bytes.items.len) batch.value_bytes.items[last] &= mask;
}

/// Copies `options.dictionary_fields` after checking it. Each field must be
/// listed once, be selected when `fields` selects some, and be a flat
/// BYTE_ARRAY leaf. A dictionary's int32 indices stay below 2^31, so `max_rows`
/// is bounded when any field is in dictionary form.
fn checkDictionaryFields(allocator: std.mem.Allocator, reader: *const reader_mod.Reader, options: RecordBatchReaderOptions) Error![]usize {
    const dictionary = try allocator.dupe(usize, options.dictionary_fields);
    errdefer allocator.free(dictionary);
    if (dictionary.len == 0) return dictionary;
    if (options.max_rows > std.math.maxInt(i32)) return error.InvalidOptions;
    const schema = reader.metadata.schema;
    if (schema.len == 0) return error.InvalidSchema;
    for (dictionary, 0..) |field, i| {
        if (field >= schema[0].num_children) return error.ColumnOutOfRange;
        for (dictionary[0..i]) |previous| if (previous == field) return error.InvalidOptions;
        if (options.fields.len > 0 and std.mem.indexOfScalar(usize, options.fields, field) == null) return error.InvalidOptions;
        const span = try topLevelLeaves(schema, field);
        if (span.count != 1) return error.DictionaryUnsupported;
        const column = reader.metadata.columns[span.first];
        if (column.physical_type != .byte_array or column.max_repetition_level != 0) return error.DictionaryUnsupported;
    }
    return dictionary;
}

/// Copies `options.view_fields` after checking it. Each field must be listed
/// once, be selected when `fields` selects some, not be a dictionary field, and
/// be a flat BYTE_ARRAY leaf.
fn checkViewFields(allocator: std.mem.Allocator, reader: *const reader_mod.Reader, options: RecordBatchReaderOptions) Error![]usize {
    const view_fields = try allocator.dupe(usize, options.view_fields);
    errdefer allocator.free(view_fields);
    if (view_fields.len == 0) return view_fields;
    const schema = reader.metadata.schema;
    if (schema.len == 0) return error.InvalidSchema;
    for (view_fields, 0..) |field, i| {
        if (field >= schema[0].num_children) return error.ColumnOutOfRange;
        for (view_fields[0..i]) |previous| if (previous == field) return error.InvalidOptions;
        if (options.fields.len > 0 and std.mem.indexOfScalar(usize, options.fields, field) == null) return error.InvalidOptions;
        if (std.mem.indexOfScalar(usize, options.dictionary_fields, field) != null) return error.InvalidOptions;
        const span = try topLevelLeaves(schema, field);
        if (span.count != 1) return error.ViewUnsupported;
        const column = reader.metadata.columns[span.first];
        if (column.physical_type != .byte_array or column.max_repetition_level != 0) return error.ViewUnsupported;
    }
    return view_fields;
}

/// Marks the leaves in `columns` among the `count` of the file. Each may be listed once.
fn markColumns(allocator: std.mem.Allocator, columns: []const usize, count: usize) Error![]bool {
    const marked = try allocator.alloc(bool, count);
    errdefer allocator.free(marked);
    @memset(marked, false);
    for (columns) |column| {
        if (column >= count) return error.ColumnOutOfRange;
        if (marked[column]) return error.InvalidOptions;
        marked[column] = true;
    }
    return marked;
}

/// The top-level fields that the leaves in `columns` lie in, in the order they are first listed.
fn fieldsOfColumns(allocator: std.mem.Allocator, schema: []const metadata.SchemaNode, columns: []const usize) Error![]usize {
    var fields: std.ArrayList(usize) = .empty;
    errdefer fields.deinit(allocator);
    for (columns) |column| {
        var index: usize = 1;
        var leaves: usize = 0;
        var field: usize = 0;
        while (true) : (field += 1) {
            index = skipSubtree(schema, index, &leaves) orelse return error.InvalidMetadata;
            if (leaves > column) break;
        }
        if (std.mem.indexOfScalar(usize, fields.items, field) == null) try fields.append(allocator, field);
    }
    return fields.toOwnedSlice(allocator);
}

/// Leaves of one top-level field: the first leaf index and their count.
const TopLevel = struct { first: usize, count: usize };

fn topLevelLeaves(schema: []const metadata.SchemaNode, field: usize) Error!TopLevel {
    if (schema.len == 0 or field >= schema[0].num_children) return error.ColumnOutOfRange;
    var index: usize = 1;
    var leaf: usize = 0;
    for (0..field) |_| index = skipSubtree(schema, index, &leaf) orelse return error.InvalidMetadata;
    const first = leaf;
    _ = skipSubtree(schema, index, &leaf) orelse return error.InvalidMetadata;
    return .{ .first = first, .count = leaf - first };
}

/// Returns the index after the subtree at `index`, adding its leaves to `leaves`.
fn skipSubtree(schema: []const metadata.SchemaNode, index: usize, leaves: *usize) ?usize {
    if (index >= schema.len) return null;
    const node = schema[index];
    if (!node.isGroup()) {
        leaves.* += 1;
        return index + 1;
    }
    var next = index + 1;
    for (0..node.num_children) |_| next = skipSubtree(schema, next, leaves) orelse return null;
    return next;
}

/// Every repeated leaf must start a record at the first entry no batch has
/// taken, so a window that begins inside a record is corrupt.
fn checkRecordStarts(leaves: []const Leaf) Error!void {
    for (leaves) |*leaf| {
        const batch = &leaf.pages.batch;
        if (batch.max_repetition_level != 0 and leaf.entry < batch.len and batch.rep_levels.items[leaf.entry] != 0) return error.CorruptPage;
    }
}

/// Entries to add to a leaf's window: at most `want` and `max_step`, and, once
/// the batch has `complete` records, at most `room` (see `RecordBatchReader.stepRoom`).
fn stepEntries(leaf: *Leaf, want: usize, complete: usize, room: usize) usize {
    const records = completeRecords(leaf, want);
    if (records == 0 or complete == 0) return @min(want, first_step);
    return @min(want, max_step, @max(1, room));
}

/// Records complete in every leaf's window, at most `limit`.
fn completeAll(leaves: []Leaf, limit: usize) usize {
    var complete = limit;
    for (leaves) |*leaf| complete = @min(complete, completeRecords(leaf, complete));
    return complete;
}

/// Number of records of `leaf`, at most `limit`, that end inside its window.
/// A repeated leaf's last record may continue in entries not decoded yet, so
/// it is not counted while the chunk has entries beyond the window. The record
/// starts are counted once: `scanned` entries of the window are kept counted.
fn completeRecords(leaf: *Leaf, limit: usize) usize {
    const batch = &leaf.pages.batch;
    if (batch.max_repetition_level == 0) return @min(limit, batch.len - leaf.entry);
    var index = leaf.entry + leaf.scanned;
    while (index + bits.level_block <= batch.len) : (index += bits.level_block) {
        const starts = bits.countZeroLevels(batch.rep_levels.items[index..][0..bits.level_block]);
        if (leaf.starts + starts > limit) break;
        leaf.starts += starts;
    }
    while (index < batch.len and leaf.starts <= limit) : (index += 1) {
        leaf.starts += @intFromBool(batch.rep_levels.items[index] == 0);
    }
    leaf.scanned = index - leaf.entry;
    if (leaf.pages.pending() != 0) return @min(limit, leaf.starts -| 1);
    return @min(limit, leaf.starts);
}

/// Entries and slots of the next `records` records of flat `leaf`. A flat leaf
/// has one entry and one slot per record.
fn recordSpan(leaf: *const Leaf, records: usize) Error!RecordSpan {
    const entries = records;
    return .{ .entries = entries, .slots = records, .cost = try spanCost(leaf, entries, records) };
}

/// Output cost of a span of `entries` level entries holding `slots` slots: 4
/// bytes per entry, and for each slot a value of its width and one byte of
/// validity. A byte-array slot costs its length, and a
/// span's slots are contiguous, so their lengths come from two offsets.
fn spanCost(leaf: *const Leaf, entries: usize, slots: usize) Error!usize {
    const batch = &leaf.pages.batch;
    const per_entry = 4 * entries;
    return switch (batch.physical_type) {
        .byte_array => {
            if (slots == 0) return per_entry;
            if (batch.offsets.items.len < leaf.slot + slots + 1) return error.InvalidMetadata;
            const bytes = batch.offsets.items[leaf.slot + slots] - batch.offsets.items[leaf.slot];
            const per_slot: usize = if (leaf.view) 5 + view_extra_cost else 5;
            return per_entry + per_slot * slots + bytes;
        },
        else => per_entry + (try fixedWidth(batch) + 1) * slots,
    };
}

/// The span of the first `records` records of `leaf`. A repeated leaf keeps
/// its span in `cursor` and extends it one record at a time, so a count that
/// grows costs only the new records; a smaller count walks from the start.
fn spanOf(leaf: *Leaf, records: usize) Error!RecordSpan {
    if (leaf.pages.batch.max_repetition_level == 0) return recordSpan(leaf, records);
    if (records < leaf.cursor.records) leaf.cursor = .{};
    leaf.cursor = try advanceTo(leaf, leaf.cursor, records);
    return .{ .entries = leaf.cursor.entries, .slots = leaf.cursor.slots, .cost = try spanCost(leaf, leaf.cursor.entries, leaf.cursor.slots) };
}

/// Extends the span `from` of repeated `leaf` to `records` records.
fn advanceTo(leaf: *const Leaf, from: Cursor, records: usize) Error!Cursor {
    if (records <= from.records) return from;
    const batch = &leaf.pages.batch;
    const first = leaf.entry + from.entries;
    if (first >= batch.len) return .{ .records = records, .entries = from.entries, .slots = from.slots };
    // The records end where the record after them starts. The first entry starts one of
    // them, whatever its level.
    const entries = 1 + bits.indexOfZeroLevel(batch.rep_levels.items[first + 1 .. batch.len], records - from.records);
    const slots = bits.countAtLeast(batch.def_levels.items[first..][0..entries], batch.element_definition_level);
    return .{ .records = records, .entries = from.entries + entries, .slots = from.slots + slots };
}

/// The span one record past `from` in a repeated leaf: the entries of the next
/// record and the slots among them. A slot is an entry at or above the
/// element's definition level, nulls included.
fn stepRecord(leaf: *const Leaf, from: Cursor) Error!Cursor {
    const batch = &leaf.pages.batch;
    var entry = leaf.entry + from.entries;
    var slot = leaf.slot + from.slots;
    var first = true;
    while (entry < batch.len and (first or batch.rep_levels.items[entry] != 0)) : (first = false) {
        const definition: u16 = if (batch.definitionLevels()) |levels| levels[entry] else if (batch.max_definition_level == 0) 0 else @intFromBool(!batch.isNull(slot));
        slot += @intFromBool(definition >= batch.element_definition_level);
        entry += 1;
    }
    return .{ .records = from.records + 1, .entries = entry - leaf.entry, .slots = slot - leaf.slot };
}

fn fixedWidth(batch: *const ColumnChunk) Error!usize {
    return batch.physical_type.fixedWidth(batch.type_length) orelse switch (batch.physical_type) {
        .boolean => 1,
        else => error.UnsupportedPhysicalType,
    };
}

/// Empties the window when batches have taken every entry of it.
fn clearTaken(leaf: *Leaf) void {
    const window = &leaf.pages.batch;
    if (leaf.entry == 0 or leaf.entry < window.len) return;
    window.clear();
    startWindow(leaf);
}

/// Drops the entries that earlier batches took, so the window starts at the
/// first entry no batch has taken.
fn compact(allocator: std.mem.Allocator, leaf: *Leaf, remap: *std.ArrayList(u32)) Error!void {
    clearTaken(leaf);
    if (leaf.entry == 0) return;
    const window = &leaf.pages.batch;
    if (window.dictionary) {
        // The entries that are left get a dictionary of their own.
        var rest: ColumnChunk = .{};
        errdefer rest.deinit(allocator);
        try appendRange(allocator, &rest, window, leaf.entry, window.len, leaf.slot, window.value_count, remap);
        rest.row_count = rowCountOf(&rest);
        window.deinit(allocator);
        window.* = rest;
    } else try shiftWindow(window, leaf.entry, leaf.slot);
    startWindow(leaf);
}

/// Entries to decode next for about `want` more of the rows in `segment`. Moves `leaf` past
/// the pages that hold none of them.
fn stepOver(leaf: *Leaf, segment: []const Interval, want: usize) usize {
    while (leaf.range < segment.len and segment[leaf.range].end <= leaf.row) leaf.range += 1;
    // A repeated leaf ends its last row where the next one starts.
    if (leaf.range == segment.len) return @min(want, first_step);
    const next = @max(segment[leaf.range].start, leaf.row);
    if (!leaf.pages.reaches(next)) {
        // The row that is started may go on in this page.
        if (leaf.keeps and leaf.pages.cursor.left > 0) return first_step;
        leaf.row = leaf.pages.skipTo(next);
        leaf.started = false;
        leaf.keeps = false;
    }
    var end = next;
    var left: u64 = want;
    for (segment[leaf.range..]) |range| {
        const start = @max(range.start, leaf.row);
        end = @min(range.end, start +| left);
        left -= end - start;
        if (left == 0 or end - leaf.row >= max_step) break;
    }
    const entries = if (leaf.pages.batch.max_repetition_level == 0) end - leaf.row else @max(end - leaf.row, want);
    return @intCast(@min(entries, max_step));
}

/// A place in a window: an entry, and the value slot it has or the next one has.
const Place = struct {
    entry: usize,
    slot: usize,

    fn after(place: Place, count: Place) Place {
        return .{ .entry = place.entry + count.entry, .slot = place.slot + count.slot };
    }
};

/// Drops the rows outside `segment` among the entries of the window from `from` on, whose
/// slots start at `slot`, and moves `leaf` past them. Rows after the last range stay: the next
/// segment may read on with them.
fn sift(leaf: *Leaf, segment: []const Interval, from: usize, slot: usize) Error!void {
    const window = &leaf.pages.batch;
    const nested = window.max_repetition_level != 0;
    const end: Place = .{ .entry = window.len, .slot = window.value_count };
    var read: Place = .{ .entry = from, .slot = slot };
    var write = read;
    const nulls = if (window.null_slots == 0) 0 else end.slot - slot - bits.count(window.validity_bits.items, slot, end.slot - slot);
    var starts: RowStarts = undefined;
    if (nested) {
        starts = .init(window, from);
        // The entries that go on with the row started last.
        const count = starts.pass(1).count;
        if (count.entry > 0) {
            if (!leaf.started) return error.CorruptPage;
            if (leaf.keeps) write = try moveEntries(window, read, write, count);
            read = read.after(count);
        }
    }
    while (read.entry < end.entry) {
        while (leaf.range < segment.len and segment[leaf.range].end <= leaf.row) leaf.range += 1;
        const start = if (leaf.range < segment.len) segment[leaf.range].start else leaf.row;
        const keep = start <= leaf.row;
        const until = if (!keep) start else if (leaf.range < segment.len) segment[leaf.range].end else std.math.maxInt(u64);
        const left = end.entry - read.entry;
        const rows: usize = @intCast(@min(until - leaf.row, left));
        var count: Place = .{ .entry = rows, .slot = rows };
        var passed = rows;
        if (nested) {
            const step = starts.pass(rows);
            count = step.count;
            // The last row of the window has started, and no start after it was found.
            passed = if (step.found) rows else step.starts + 1;
        }
        leaf.row += passed;
        if (keep) write = try moveEntries(window, read, write, count);
        read = read.after(count);
        leaf.started = true;
        leaf.keeps = keep;
    }
    if (write.entry == end.entry) return;
    try endWindow(window, write);
    if (window.null_slots != 0) window.null_slots -= nulls - (write.slot - slot - bits.count(window.validity_bits.items, slot, write.slot - slot));
}

/// Walks the entries of a repeated leaf's window from row start to row start, 64 entries at a
/// time. The entries before the one it stands at may be written over.
const RowStarts = struct {
    repetitions: []const u16,
    definitions: []const u16,
    element_definition: u16,
    /// The entry it stands at, in the block of entries from `block` to `block_end`.
    entry: usize,
    block: usize,
    block_end: usize,
    /// Bits of the block's entries: those that start a row and were not passed yet, and those
    /// from `entry` on that have a slot.
    starts: u64 = 0,
    slots: u64 = 0,

    const Step = struct {
        count: Place,
        /// Row starts passed, and whether they are as many as were asked for.
        starts: usize,
        found: bool,
    };

    fn init(window: *const ColumnChunk, entry: usize) RowStarts {
        return .{ .repetitions = window.rep_levels.items, .definitions = window.def_levels.items, .element_definition = window.element_definition_level, .entry = entry, .block = entry, .block_end = entry };
    }

    /// Goes to the `nth` row start that was not passed yet, counted from 1, or to the end of
    /// the window. Returns the entries and slots on the way.
    fn pass(walk: *RowStarts, nth: usize) Step {
        var count: Place = .{ .entry = 0, .slot = 0 };
        var left = nth;
        while (true) {
            const here = @popCount(walk.starts);
            if (here >= left) break;
            left -= here;
            count = count.after(.{ .entry = walk.block_end - walk.entry, .slot = @popCount(walk.slots) });
            walk.entry = walk.block_end;
            walk.block = walk.block_end;
            walk.block_end = @min(walk.block + bits.level_block, walk.repetitions.len);
            walk.starts = bits.atMost(walk.repetitions[walk.block..walk.block_end], 0);
            walk.slots = bits.atLeast(walk.definitions[walk.block..walk.block_end], walk.element_definition);
            if (walk.block == walk.block_end) return .{ .count = count, .starts = nth - left, .found = false };
        }
        while (left > 1) : (left -= 1) walk.starts &= walk.starts - 1;
        const entry = walk.block + @ctz(walk.starts);
        const before = (walk.starts & (~walk.starts +% 1)) - 1;
        count = count.after(.{ .entry = entry - walk.entry, .slot = @popCount(walk.slots & before) });
        walk.entry = entry;
        walk.slots &= ~before;
        walk.starts &= walk.starts - 1;
        return .{ .count = count, .starts = nth, .found = true };
    }
};

/// Moves the entries `from` to `from + count` of `window` down to `to`, and returns the place
/// after them. A window in dictionary form keeps its dictionary.
fn moveEntries(window: *ColumnChunk, from: Place, to: Place, count: Place) Error!Place {
    const after = to.after(count);
    if (from.entry == to.entry) return after;
    inline for (.{ &window.def_levels, &window.rep_levels }) |levels| {
        if (levels.items.len > 0) @memmove(levels.items[to.entry..][0..count.entry], levels.items[from.entry..][0..count.entry]);
    }
    if (from.slot == to.slot or count.slot == 0) return after;
    if (window.max_definition_level > 0) bits.move(window.validity_bits.items, to.slot, from.slot, count.slot);
    if (window.physical_type == .byte_array) {
        const offsets = window.offsets.items;
        const base = offsets[from.slot];
        const start = offsets[to.slot];
        if (!window.dictionary) @memmove(window.bytes.items[start..][0 .. offsets[from.slot + count.slot] - base], window.bytes.items[base..offsets[from.slot + count.slot]]);
        for (offsets[to.slot + 1 ..][0..count.slot], offsets[from.slot + 1 ..][0..count.slot]) |*offset, source| offset.* = source - base + start;
        if (!window.dictionary) return after;
    }
    if (window.physical_type == .boolean) {
        bits.move(window.value_bytes.items, to.slot, from.slot, count.slot);
        return after;
    }
    const width = if (window.dictionary) @sizeOf(u32) else try fixedWidth(window);
    @memmove(window.value_bytes.items[to.slot * width ..][0 .. count.slot * width], window.value_bytes.items[from.slot * width ..][0 .. count.slot * width]);
    return after;
}

/// Ends `window` at `end`, whose earlier entries stay as they are.
fn endWindow(window: *ColumnChunk, end: Place) Error!void {
    if (window.def_levels.items.len > 0) window.def_levels.shrinkRetainingCapacity(end.entry);
    if (window.rep_levels.items.len > 0) window.rep_levels.shrinkRetainingCapacity(end.entry);
    if (window.max_definition_level > 0) window.validity_bits.shrinkRetainingCapacity((end.slot + 7) / 8);
    if (window.physical_type == .byte_array) {
        window.offsets.shrinkRetainingCapacity(end.slot + 1);
        if (!window.dictionary) window.bytes.shrinkRetainingCapacity(window.offsets.items[end.slot]);
    }
    if (window.physical_type == .boolean) {
        window.value_bytes.shrinkRetainingCapacity((end.slot + 7) / 8);
    } else if (window.dictionary or window.physical_type != .byte_array) {
        window.value_bytes.shrinkRetainingCapacity(end.slot * if (window.dictionary) @sizeOf(u32) else try fixedWidth(window));
    }
    window.len = end.entry;
    window.value_count = end.slot;
    window.null_entries = if (window.definitionLevels()) |levels| window.len - bits.countAtLeast(levels, window.max_definition_level) else end.slot - if (window.max_definition_level > 0) bits.count(window.validity_bits.items, 0, end.slot) else end.slot;
    window.row_count = rowCountOf(window);
}

/// Moves the entries of `window` from `entry` on, and their slots from `slot` on, to its
/// front. The buffers keep their capacity, which the next batch fills again.
fn shiftWindow(window: *ColumnChunk, entry: usize, slot: usize) Error!void {
    const slots = window.value_count - slot;
    shiftItems(&window.def_levels, @min(entry, window.def_levels.items.len));
    shiftItems(&window.rep_levels, @min(entry, window.rep_levels.items.len));
    if (window.max_definition_level > 0) shiftBits(&window.validity_bits, slot, slots);
    switch (window.physical_type) {
        .byte_array => {
            const base = window.offsets.items[slot];
            shiftItems(&window.bytes, base);
            shiftItems(&window.offsets, slot);
            for (window.offsets.items) |*offset| offset.* -= base;
        },
        .boolean => shiftBits(&window.value_bytes, slot, slots),
        else => shiftItems(&window.value_bytes, slot * try fixedWidth(window)),
    }
    window.len -= entry;
    window.value_count = slots;
    if (window.null_slots != 0) window.null_slots = slots - bits.count(window.validity_bits.items, 0, slots);
    window.null_entries = if (window.definitionLevels()) |levels| window.len - bits.countAtLeast(levels, window.max_definition_level) else window.null_slots;
    window.row_count = rowCountOf(window);
}

/// Drops the first `count` items of `list`.
fn shiftItems(list: anytype, count: usize) void {
    const left = list.items.len - count;
    @memmove(list.items[0..left], list.items[count..]);
    list.shrinkRetainingCapacity(left);
}

/// Moves the `len` bits of `list` from bit `from` on to its front.
fn shiftBits(list: anytype, from: usize, len: usize) void {
    bits.move(list.items, 0, from, len);
    list.shrinkRetainingCapacity((len + 7) / 8);
}

/// Sets `leaf` to the first entry of a window whose earlier entries are gone.
fn startWindow(leaf: *Leaf) void {
    if (leaf.pages.batch.dictionary) leaf.pages.scratch.renumberDictionary();
    leaf.entry = 0;
    leaf.slot = 0;
}

/// Records in a batch: its entries for a flat column, its record starts for a repeated one.
fn rowCountOf(batch: *const ColumnChunk) usize {
    if (batch.max_repetition_level == 0) return batch.len;
    var rows: usize = 0;
    for (batch.rep_levels.items) |level| rows += @intFromBool(level == 0);
    return rows;
}

/// Copies entries `[entry_from, entry_to)` and slots `[slot_from, slot_to)` of
/// `src` onto the end of `dst`.
fn appendRange(allocator: std.mem.Allocator, dst: *ColumnChunk, src: *const ColumnChunk, entry_from: usize, entry_to: usize, slot_from: usize, slot_to: usize, remap: *std.ArrayList(u32)) Error!void {
    const slots = slot_to - slot_from;
    const first_slot = dst.value_count;
    dst.physical_type = src.physical_type;
    dst.type_length = src.type_length;
    dst.max_definition_level = src.max_definition_level;
    dst.max_repetition_level = src.max_repetition_level;
    dst.element_definition_level = src.element_definition_level;
    dst.layout = .spaced;
    dst.dictionary = src.dictionary;

    var nulls: usize = 0;
    if (src.max_definition_level > 0) {
        const old_len = dst.validity_bits.items.len;
        try dst.validity_bits.resize(allocator, (first_slot + slots + 7) / 8);
        bits.fillBytes(dst.validity_bits.items[old_len..], 0);
        if (src.null_slots == 0) {
            bits.fill(dst.validity_bits.items, first_slot, slots, true);
        } else {
            bits.copy(dst.validity_bits.items, first_slot, src.validity_bits.items, slot_from, slots);
            nulls = slots - bits.count(src.validity_bits.items, slot_from, slots);
        }
    }
    switch (src.physical_type) {
        .byte_array => if (src.dictionary) {
            try appendDictionarySlots(allocator, dst, src, slot_from, slot_to, remap);
        } else {
            if (dst.offsets.items.len == 0) try dst.offsets.append(allocator, 0);
            const base = src.offsets.items[slot_from];
            const end = src.offsets.items[slot_to];
            const dst_base = dst.bytes.items.len;
            try dst.bytes.appendSlice(allocator, src.bytes.items[base..end]);
            try dst.offsets.ensureUnusedCapacity(allocator, slots);
            for (src.offsets.items[slot_from + 1 .. slot_to + 1]) |offset| {
                const rebased = dst_base + (offset - base);
                dst.offsets.appendAssumeCapacity(std.math.cast(u32, rebased) orelse return error.OutputTooLarge);
            }
        },
        .boolean => {
            const old_len = dst.value_bytes.items.len;
            try dst.value_bytes.resize(allocator, (first_slot + slots + 7) / 8);
            bits.fillBytes(dst.value_bytes.items[old_len..], 0);
            bits.copy(dst.value_bytes.items, first_slot, src.value_bytes.items, slot_from, slots);
        },
        else => {
            const width = try fixedWidth(src);
            try dst.value_bytes.appendSlice(allocator, src.value_bytes.items[slot_from * width ..][0 .. slots * width]);
        },
    }
    if (src.max_definition_level > 1 or src.max_repetition_level != 0) try dst.def_levels.appendSlice(allocator, src.def_levels.items[entry_from..entry_to]);
    if (src.max_repetition_level != 0) try dst.rep_levels.appendSlice(allocator, src.rep_levels.items[entry_from..entry_to]);
    if (src.definitionLevels()) |definitions| {
        dst.null_entries += entry_to - entry_from - bits.countAtLeast(definitions[entry_from..entry_to], src.max_definition_level);
    } else {
        dst.null_entries += nulls;
    }
    dst.len += entry_to - entry_from;
    dst.value_count += slots;
    dst.null_slots += nulls;
}

/// Copies slots `[slot_from, slot_to)` of a dictionary `src` onto the end of
/// `dst`, with the dictionary entries those slots reference, numbered in their
/// first-use order. Each slot's length is the difference of the source's
/// cumulative offsets, which already carry the slot's output charge. `remap`
/// holds the new index of each source entry while the copy runs.
fn appendDictionarySlots(allocator: std.mem.Allocator, dst: *ColumnChunk, src: *const ColumnChunk, slot_from: usize, slot_to: usize, remap: *std.ArrayList(u32)) Error!void {
    const unmapped = std.math.maxInt(u32);
    if (dst.dict_offsets.items.len == 0) try dst.dict_offsets.append(allocator, 0);
    if (dst.offsets.items.len == 0) try dst.offsets.append(allocator, 0);
    try remap.resize(allocator, if (src.dict_offsets.items.len == 0) 0 else src.dict_offsets.items.len - 1);
    @memset(remap.items, unmapped);
    try dst.value_bytes.ensureUnusedCapacity(allocator, (slot_to - slot_from) * @sizeOf(u32));
    try dst.offsets.ensureUnusedCapacity(allocator, slot_to - slot_from);
    const indices = src.dictionaryIndices();
    var total: usize = dst.offsets.items[dst.offsets.items.len - 1];
    for (slot_from..slot_to) |slot| {
        var index: u32 = 0;
        if (src.null_slots == 0 or bits.get(src.validity_bits.items, slot)) {
            const old = indices[slot];
            if (remap.items[old] == unmapped) {
                const entry = src.dictionaryEntry(old);
                if (dst.bytes.items.len + entry.len > std.math.maxInt(u32)) return error.OutputTooLarge;
                try dst.bytes.appendSlice(allocator, entry);
                try dst.dict_offsets.append(allocator, @intCast(dst.bytes.items.len));
                remap.items[old] = std.math.cast(u32, dst.dict_offsets.items.len - 2) orelse return error.OutputTooLarge;
            }
            index = remap.items[old];
        }
        dst.value_bytes.appendSliceAssumeCapacity(std.mem.asBytes(&index));
        total += src.offsets.items[slot + 1] - src.offsets.items[slot];
        dst.offsets.appendAssumeCapacity(std.math.cast(u32, total) orelse return error.OutputTooLarge);
    }
}

/// Gives the next `records` records of `leaf` to the batch being returned.
fn commitRecords(leaf: *Leaf, records: usize) Error!void {
    const span = try spanOf(leaf, records);
    leaf.batch_entry = leaf.entry;
    leaf.batch_slot = leaf.slot;
    leaf.entry += span.entries;
    leaf.slot += span.slots;
    // The walk and the count were relative to the entry that just moved.
    leaf.cursor = .{};
    leaf.scanned = 0;
    leaf.starts = 0;
}

/// Copies the batch's records of `leaf` into `out` when a view of the window cannot hold
/// them: those of a repeated leaf, whose view is a batch of its own, and those inside a
/// dictionary window, since a dictionary holds only the entries of its batch, numbered from
/// the first slot.
fn copyBatch(allocator: std.mem.Allocator, leaf: *Leaf, remap: *std.ArrayList(u32)) Error!void {
    const window = &leaf.pages.batch;
    leaf.copied = window.max_repetition_level != 0 or (window.dictionary and leaf.batch_slot != 0);
    if (leaf.copied) try appendRange(allocator, &leaf.out, window, leaf.batch_entry, leaf.entry, leaf.batch_slot, leaf.slot, remap);
}

// --- Arrays of records ---

const AssembleError = reader_mod.ReadError || arrow.Error || error{ InvalidSchema, UnsupportedLogicalType, TimestampOutOfRange, DecimalOutOfRange, DictionaryUnsupported, ViewUnsupported };

/// Leaf input of `assemble`: entries `[entry, entry_end)` and slots
/// `[slot, slot_end)` of `batch`. `entry` and `slot` advance as records consume
/// them, so a complete assembly leaves them at their ends.
const LeafWindow = struct {
    batch: *const reader_mod.ColumnChunk,
    entry: usize,
    entry_end: usize,
    slot: usize,
    slot_end: usize,

    /// Every entry and slot of `batch`.
    pub fn ofBatch(batch: *const reader_mod.ColumnChunk) LeafWindow {
        return .{ .batch = batch, .entry = 0, .entry_end = batch.len, .slot = 0, .slot_end = batch.value_count };
    }

    fn definition(column: *const LeafWindow) AssembleError!u16 {
        if (column.entry >= column.entry_end) return error.InvalidMetadata;
        const batch = column.batch;
        if (batch.definitionLevels()) |levels| return levels[column.entry];
        if (batch.max_definition_level == 0) return 0;
        if (column.slot >= column.slot_end) return error.InvalidMetadata;
        return @intFromBool(!batch.isNull(column.slot));
    }

    fn advance(column: *LeafWindow) AssembleError!void {
        if (try column.definition() >= column.batch.element_definition_level) column.slot += 1;
        column.entry += 1;
    }
};

const Kind = enum { primitive, structure, list, map };

/// How a primitive's stored values become Arrow values. Resolved once, when
/// the schema is read, so no value is checked against a format string.
const Value = enum {
    boolean,
    /// BYTE_ARRAY as binary.
    binary,
    /// BYTE_ARRAY annotated as UTF-8; every value is checked.
    utf8,
    /// Stored bytes are the Arrow bytes: fixed-width integers, floats, dates,
    /// times, timestamps, and FIXED_LEN_BYTE_ARRAY.
    fixed,
    /// Decimal stored as INT32, INT64, BYTE_ARRAY, or FIXED_LEN_BYTE_ARRAY.
    decimal,
    /// Deprecated INT96 timestamp, converted to nanoseconds.
    int96,
    /// INT32 holding an 8- or 16-bit integer, narrowed with a range check.
    int8,
    uint8,
    int16,
    uint16,
    /// UNKNOWN: an Arrow null array. Every value is null, and no value is stored.
    unknown,
};

const Node = struct {
    name: []const u8,
    format: []const u8,
    nullable: bool,
    definition: u16,
    repetition: u16,
    /// Absolute file column of a primitive node.
    column: usize = 0,
    /// Leaf range in the plan's columns.
    first_leaf: usize,
    leaf_end: usize,
    kind: Kind,
    children: []*Node = &.{},
    /// Physical type of a primitive node.
    physical: metadata.PhysicalType = .boolean,
    value: Value = .boolean,
    /// Byte width of a fixed-width value; 0 for byte arrays and booleans.
    width: usize = 0,
    /// No node of this subtree repeats, so every leaf has one entry per row
    /// and the subtree is copied by column.
    flat: bool = false,
    /// Position among the plan's adopted leaves, for a leaf that an export can
    /// adopt; null otherwise.
    adopt: ?usize = null,
    /// A flat BYTE_ARRAY leaf exported as a dictionary array: its values are
    /// the int32 indices in the leaf's batch, and the dictionary is `dict_*`.
    dictionary: bool = false,
    /// A flat BYTE_ARRAY leaf exported as a binary or utf-8 view array: `views`
    /// holds its 16-byte views and `sizes` the length of its data buffer.
    view: bool = false,
    /// Exported with 64-bit offsets (`U`, `Z`, `+L`): the 32-bit offsets are
    /// assembled, then widened into the array's own buffer.
    wide: bool = false,

    // State of the current assembly, set by `carve` and `assemble`.
    len: usize = 0,
    nulls: usize = 0,
    /// Bytes of `values` written so far.
    used: usize = 0,
    /// Entries of `offsets` written so far.
    offsets_used: usize = 0,
    validity: []u8 = &.{},
    values: []u8 = &.{},
    offsets: []i32 = &.{},
    /// Dictionary of a dictionary node: `dict_len + 1` offsets and their bytes,
    /// set by `adoptLeaf`.
    dict_offsets: []const i32 = &.{},
    dict_values: []const u8 = &.{},
    dict_len: usize = 0,
    /// Views of a view node and the variadic buffer sizes, set by `carveViews`.
    views: []u8 = &.{},
    sizes: []i64 = &.{},
};

/// Bytes of a dictionary with no entries: the one empty entry that keeps index 0 in range.
const empty_dictionary_bytes = [1]u8{0};

/// What an adopted leaf without any value points at, since its batch may have no buffer.
const no_values: [1]u8 align(64) = .{0};

/// Schema tree of the selected fields, built once per reader and selection.
const Plan = struct {
    arena: std.heap.ArenaAllocator,
    root: *Node,
    /// Absolute file column of each selected leaf, in output order.
    leaf_columns: []usize,
    /// The primitive node of each selected leaf, in output order.
    leaves: []*const Node,
    /// Leaf inputs for `assemble`, one per selected leaf. The caller sets them.
    columns: []LeafWindow,
    /// Whether flat fields are copied by column. False builds every field one
    /// record at a time, the path of repeated fields; both give the same arrays.
    by_column: bool = true,
    /// Leaf indices of the leaves an export can adopt, in output order.
    adopt_leaves: []usize,
    /// Set by `assemble` for the call in progress: the adopted leaves take their
    /// buffers from the batches it is given.
    adopting: bool = false,

    /// `fields` lists top-level field indices in output order; null selects every field.
    /// `selected` marks the leaves of the file that are read, or is null for all those of the
    /// fields; a struct or a list keeps the children with such leaves, and a map must keep both.
    /// `dictionary` lists the selected top-level fields exported in dictionary form,
    /// and `views` those exported as view arrays.
    pub fn init(allocator: std.mem.Allocator, schema: []const metadata.SchemaNode, column_count: usize, fields: ?[]const usize, selected: ?[]const bool, dictionary: []const usize, views: []const usize) AssembleError!Plan {
        var arena = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();
        const nodes = arena.allocator();
        var index: usize = 0;
        var column: usize = 0;
        const root = try parseNode(nodes, schema, &index, &column, 0, 0, true);
        if (index != schema.len or column != column_count) return error.InvalidSchema;
        var leaf_count = column;
        if (fields) |listed| {
            const children = try nodes.alloc(*Node, listed.len);
            leaf_count = 0;
            for (listed, 0..) |field, i| {
                if (field >= root.children.len) return error.ColumnOutOfRange;
                for (listed[0..i]) |previous| if (previous == field) return error.InvalidSchema;
                const child = root.children[field];
                if (selected) |marked| try prune(child, marked);
                numberLeaves(child, &leaf_count);
                children[i] = child;
            }
            root.children = children;
        }
        root.first_leaf = 0;
        root.leaf_end = leaf_count;
        for (root.children) |child| _ = markFlat(child);
        for (dictionary) |field| {
            const child = try selectedChild(root, fields, field);
            if (child.kind != .primitive or !child.flat or (child.value != .binary and child.value != .utf8)) return error.DictionaryUnsupported;
            child.dictionary = true;
        }
        for (views) |field| {
            const child = try selectedChild(root, fields, field);
            if (child.kind != .primitive or !child.flat or (child.value != .binary and child.value != .utf8)) return error.ViewUnsupported;
            if (child.dictionary) return error.InvalidSchema;
            child.view = true;
        }
        const leaf_columns = try nodes.alloc(usize, leaf_count);
        const leaves = try nodes.alloc(*const Node, leaf_count);
        collectLeaves(root, leaf_columns, leaves);
        const columns = try nodes.alloc(LeafWindow, leaf_count);
        const adopt_leaves = try nodes.alloc(usize, leaf_count);
        var adopted: usize = 0;
        markAdoptable(root, adopt_leaves, &adopted);
        return .{ .arena = arena, .root = root, .leaf_columns = leaf_columns, .leaves = leaves, .columns = columns, .adopt_leaves = adopt_leaves[0..adopted] };
    }

    pub fn deinit(plan: *Plan) void {
        plan.arena.deinit();
        plan.* = undefined;
    }

    /// Exports the byte-array fields that are neither dictionary nor view arrays,
    /// and the lists, with 64-bit offsets. Maps keep 32-bit offsets, as Arrow's
    /// map type does. Called before the first batch, so every batch of a stream
    /// has the same schema.
    pub fn useLargeOffsets(plan: *Plan) void {
        markWide(plan.root);
    }

    /// Exports the struct schema of the selected fields. The result owns its
    /// memory and releases independently of the plan.
    pub fn exportSchema(plan: *const Plan, allocator: std.mem.Allocator) AssembleError!arrow.Schema {
        const owner = try SchemaOwner.init(allocator);
        errdefer owner.destroy();
        return exportSchemaNode(owner, plan.root);
    }
};

/// Gives each list and each plain byte-array node 64-bit offsets, and its Arrow format.
fn markWide(node: *Node) void {
    for (node.children) |child| markWide(child);
    switch (node.kind) {
        .list => {
            node.wide = true;
            node.format = "+L";
        },
        .primitive => if (isByteArray(node) and !node.view) {
            node.wide = true;
            node.format = if (node.value == .utf8) "U" else "Z";
        },
        .structure, .map => {},
    }
}

/// The root child of the top-level field `field`, which `fields` maps to an
/// output position when it selects some fields.
fn selectedChild(root: *const Node, fields: ?[]const usize, field: usize) AssembleError!*Node {
    const position = if (fields) |selected| (std.mem.indexOfScalar(usize, selected, field) orelse return error.ColumnOutOfRange) else field;
    if (position >= root.children.len) return error.ColumnOutOfRange;
    return root.children[position];
}

/// Builds the struct array over `rows` root records from `plan.columns`, which
/// must hold the leaf ranges of those rows. The array owns one block, taken from
/// `pool` when it is given and allocated from `allocator` otherwise. The block
/// must outlive every descriptor of the array, which `allocator` and `pool` ensure.
///
/// `taken` is empty, or holds one batch per entry of `plan.adopt_leaves`: the
/// window of that leaf. Its column must cover the batch's first `rows` records
/// from slot 0. The array adopts those batches but for their levels, which no array
/// needs: on success `taken` is left with those alone. On error `taken` is unchanged
/// and the caller keeps it, and the block is returned to where it came from.
fn assemble(allocator: std.mem.Allocator, plan: *Plan, rows: usize, pool: ?*Pool, taken: []reader_mod.ColumnChunk) AssembleError!arrow.Array {
    const adopting = taken.len != 0;
    if (adopting and (!plan.by_column or taken.len != plan.adopt_leaves.len)) return error.InvalidMetadata;
    plan.adopting = adopting;
    defer plan.adopting = false;
    for (plan.columns, plan.leaves) |column, leaf| {
        try checkColumn(column);
        // A dictionary's values are checked in its adopted window (`adoptDictionary`).
        if (leaf.value == .utf8 and !leaf.dictionary) try checkUtf8(column);
        if ((leaf.dictionary or leaf.view) and !adopting) return error.InvalidMetadata;
    }
    const root = plan.root;
    var measure: Measure = .{};
    try measure.add(1, @sizeOf(BlockOwner));
    if (adopting) try measure.add(taken.len, @sizeOf(reader_mod.ColumnChunk));
    try measureNode(plan, root, true, rows, &measure);
    const block = if (pool) |shared| try shared.take(measure.bytes) else try allocator.alignedAlloc(u8, .@"64", measure.bytes);
    errdefer if (pool) |shared| shared.give(block) else allocator.free(block);
    var fixed = std.heap.FixedBufferAllocator.init(block);
    const block_allocator = fixed.allocator();
    const owner = try block_allocator.create(BlockOwner);
    owner.* = .{ .allocator = allocator, .block = block, .references = measure.arrays, .pool = pool };
    if (adopting) {
        owner.kept = try block_allocator.alloc(reader_mod.ColumnChunk, taken.len);
        @memset(owner.kept, .{});
    }
    try carve(block_allocator, plan, root, true, rows);
    try fill(plan, root, rows);
    const array = try describe(block_allocator, root, owner);
    // Nothing below can fail: the array now owns the adopted batches.
    for (owner.kept, taken) |*kept, *source| {
        kept.* = source.*;
        kept.def_levels = .empty;
        kept.rep_levels = .empty;
        source.* = .{ .def_levels = source.def_levels, .rep_levels = source.rep_levels };
    }
    if (pool) |shared| shared.references += 1;
    return array.*;
}

/// Sizes the block. Each allocation is charged 64 bytes of alignment slack.
const Measure = struct {
    bytes: usize = 0,
    arrays: usize = 0,

    fn add(measure: *Measure, count: usize, size: usize) AssembleError!void {
        const total = std.math.mul(usize, count, size) catch return error.OffsetOverflow;
        const with_slack = std.math.add(usize, total, 64) catch return error.OffsetOverflow;
        measure.bytes = std.math.add(usize, measure.bytes, with_slack) catch return error.OffsetOverflow;
    }
};

fn measureNode(plan: *const Plan, node: *const Node, is_root: bool, rows: usize, measure: *Measure) AssembleError!void {
    measure.arrays += 1;
    const count: usize = bufferCount(node);
    try measure.add(1, @sizeOf(arrow.Array));
    try measure.add(count, @sizeOf(?*const anyopaque));
    if (node.children.len > 0) try measure.add(node.children.len, @sizeOf(*arrow.Array));
    if (adopts(plan, node)) {
        if (node.dictionary) {
            measure.arrays += 1;
            try measure.add(1, @sizeOf(arrow.Array));
            try measure.add(3, @sizeOf(?*const anyopaque));
        }
        if (node.view) {
            try measure.add(1, try viewBytes(rows));
            try measure.add(1, @sizeOf(i64));
        }
        if (node.wide) try measure.add(1, try wideOffsetBytes(plan.columns[node.first_leaf].slot_end));
        return;
    }
    const entries = entriesOf(plan, node, is_root, rows);
    if (!is_root) try measure.add(1, (entries + 7) / 8);
    switch (node.kind) {
        .structure => {},
        .list, .map => try measure.add(1, try offsetBytes(entries)),
        .primitive => if (isByteArray(node)) {
            try measure.add(1, try offsetBytes(entries));
            try measure.add(1, try valueBytes(plan, node));
        } else if (isBool(node)) {
            try measure.add(1, (entries + 7) / 8);
        } else {
            try measure.add(1, std.math.mul(usize, entries, node.width) catch return error.OffsetOverflow);
        },
    }
    if (node.wide) try measure.add(1, try wideOffsetBytes(entries));
    for (node.children) |child| try measureNode(plan, child, false, rows, measure);
}

/// Bytes of the views of `rows` values.
fn viewBytes(rows: usize) AssembleError!usize {
    return std.math.mul(usize, rows, arrow.view_bytes) catch error.OffsetOverflow;
}

fn offsetBytes(entries: usize) AssembleError!usize {
    const count = std.math.add(usize, entries, 1) catch return error.OffsetOverflow;
    return std.math.mul(usize, count, @sizeOf(i32)) catch return error.OffsetOverflow;
}

/// Bytes of the 64-bit offsets of `entries` entries, which a wide node exports.
fn wideOffsetBytes(entries: usize) AssembleError!usize {
    const count = std.math.add(usize, entries, 1) catch return error.OffsetOverflow;
    return std.math.mul(usize, count, @sizeOf(i64)) catch return error.OffsetOverflow;
}

/// Allocates the data buffers of every node and zeroes what is read before
/// it is written: validity bitmaps and boolean values.
fn carve(allocator: std.mem.Allocator, plan: *const Plan, node: *Node, is_root: bool, rows: usize) AssembleError!void {
    if (adopts(plan, node)) {
        try adoptLeaf(node, plan.columns[node.first_leaf], rows);
        if (node.view) try carveViews(allocator, node, rows);
        return;
    }
    node.len = 0;
    node.nulls = 0;
    node.used = 0;
    node.offsets_used = 0;
    const entries = entriesOf(plan, node, is_root, rows);
    if (!is_root) {
        node.validity = try allocator.alignedAlloc(u8, .@"64", (entries + 7) / 8);
        bits.fillBytes(node.validity, 0);
    }
    switch (node.kind) {
        .structure => {},
        .list, .map => {
            node.offsets = try carveOffsets(allocator, entries);
            node.offsets_used = 1;
        },
        .primitive => if (isByteArray(node)) {
            node.offsets = try carveOffsets(allocator, entries);
            node.offsets_used = 1;
            node.values = try allocator.alignedAlloc(u8, .@"64", try valueBytes(plan, node));
        } else if (isBool(node)) {
            node.values = try allocator.alignedAlloc(u8, .@"64", (entries + 7) / 8);
            bits.fillBytes(node.values, 0);
        } else {
            node.values = try allocator.alignedAlloc(u8, .@"64", entries * node.width);
        },
    }
    for (node.children) |child| try carve(allocator, plan, child, false, rows);
}

/// Writes the views of an adopted view leaf from its window, which holds `rows`
/// values. The views point into the window's bytes, which the array adopts, so
/// the data buffer is the whole window and its length is the variadic size.
fn carveViews(allocator: std.mem.Allocator, node: *Node, rows: usize) AssembleError!void {
    node.views = try allocator.alignedAlloc(u8, .@"64", try viewBytes(rows));
    node.sizes = try allocator.alloc(i64, 1);
    node.sizes[0] = @intCast(node.values.len);
    arrow.fillViews(node.views, node.offsets, node.values);
}

fn carveOffsets(allocator: std.mem.Allocator, entries: usize) AssembleError![]i32 {
    const offsets = try allocator.alignedAlloc(i32, .@"64", entries + 1);
    offsets[0] = 0;
    return offsets;
}

/// Whether `node` is an adopted leaf of this call: its buffers come from the
/// batch it was given, not from the block.
fn adopts(plan: *const Plan, node: *const Node) bool {
    return plan.adopting and node.adopt != null;
}

/// Points an adopted leaf at the slots of the first `records` records of its batch: one for
/// each record, or for each element of a repeated leaf. The batch's validity bits and values
/// are the bits and bytes the copy would write, and its byte-array offsets start at zero, so
/// nothing is rebased. The nulls are counted over the slots the array takes.
fn adoptLeaf(node: *Node, column: LeafWindow, records: usize) AssembleError!void {
    if (column.entry != 0 or column.slot != 0 or (node.flat and (column.entry_end != records or column.slot_end != records))) return error.InvalidMetadata;
    const batch = column.batch;
    const rows = column.slot_end;
    node.len = rows;
    node.nulls = 0;
    node.used = 0;
    node.offsets_used = 0;
    if (batch.null_slots != 0) {
        if (batch.validity_bits.items.len * 8 < rows) return error.InvalidMetadata;
        node.validity = batch.validity_bits.items;
        node.nulls = rows - bits.count(node.validity, 0, rows);
    }
    if (node.dictionary) return adoptDictionary(node, batch, rows);
    switch (node.value) {
        .boolean => {
            if (batch.value_bytes.items.len * 8 < rows) return error.InvalidMetadata;
            node.values = batch.value_bytes.items;
        },
        .fixed => {
            if (batch.value_bytes.items.len < rows * node.width) return error.InvalidMetadata;
            node.values = batch.value_bytes.items;
        },
        .binary, .utf8 => {
            if (batch.offsets.items.len < rows + 1 or batch.offsets.items[0] != 0) return error.InvalidMetadata;
            const end = batch.offsets.items[rows];
            if (end > std.math.maxInt(i32)) return error.OffsetOverflow;
            if (batch.bytes.items.len < end) return error.InvalidMetadata;
            node.offsets = @as([*]i32, @ptrCast(batch.offsets.items.ptr))[0 .. rows + 1];
            node.values = batch.bytes.items;
            node.offsets_used = rows + 1;
            node.used = end;
        },
        else => return error.InvalidMetadata,
    }
    if (node.values.len == 0) node.values = @constCast(no_values[0..0]);
}

/// Points a dictionary node at the first `rows` indices of its batch and at the
/// dictionary entries they reference: the first `dictionaryLen(rows)` entries of
/// the batch's dictionary, whose offsets the batch keeps as they are. A utf8
/// node's entries are checked here, since they are the only values it exports.
fn adoptDictionary(node: *Node, batch: *const reader_mod.ColumnChunk, rows: usize) AssembleError!void {
    if (!batch.dictionary or batch.value_bytes.items.len < rows * @sizeOf(u32)) return error.InvalidMetadata;
    node.values = batch.value_bytes.items;
    const count = batch.dictionaryLen(rows);
    node.dict_len = count;
    if (count == 0) {
        node.dict_offsets = @as([*]const i32, @ptrCast(&reader_mod.empty_dictionary_offsets))[0..2];
        node.dict_values = &empty_dictionary_bytes;
        return;
    }
    const ends = batch.dict_offsets.items;
    if (ends.len < count + 1 or ends[0] != 0) return error.InvalidMetadata;
    if (ends[count] > std.math.maxInt(i32)) return error.OffsetOverflow;
    if (batch.bytes.items.len < ends[count]) return error.InvalidMetadata;
    node.dict_offsets = @as([*]const i32, @ptrCast(ends.ptr))[0 .. count + 1];
    node.dict_values = batch.bytes.items[0..ends[count]];
    if (node.value == .utf8) try checkCharacters(node.dict_values, ends[0..count]);
}

/// Creates the descriptors after the data is filled. The root descriptor is the
/// first one the owner counts, and each descriptor releases exactly once.
fn describe(allocator: std.mem.Allocator, node: *Node, owner: *BlockOwner) AssembleError!*arrow.Array {
    const array = try allocator.create(arrow.Array);
    const count = bufferCount(node);
    const buffers = try allocator.alloc(?*const anyopaque, count);
    if (count > 0) buffers[0] = if (node.nulls == 0) null else @ptrCast(node.validity.ptr);
    if (node.view) {
        buffers[1] = @ptrCast(node.views.ptr);
        buffers[2] = @ptrCast(node.values.ptr);
        buffers[3] = @ptrCast(node.sizes.ptr);
    } else {
        if (count > 1) buffers[1] = if (node.wide) @ptrCast((try widenOffsets(allocator, node.offsets)).ptr) else if (node.kind == .list or node.kind == .map or isByteArray(node)) @ptrCast(node.offsets.ptr) else @ptrCast(node.values.ptr);
        if (count == 3) buffers[2] = @ptrCast(node.values.ptr);
    }
    const children = try allocator.alloc(*arrow.Array, node.children.len);
    for (node.children, children) |child, *slot| slot.* = try describe(allocator, child, owner);
    array.* = .{
        .length = @intCast(node.len),
        .null_count = @intCast(node.nulls),
        .n_buffers = @intCast(count),
        .buffers = buffers.ptr,
        .n_children = @intCast(children.len),
        .children = if (children.len == 0) null else children.ptr,
        .dictionary = if (node.dictionary) try describeDictionary(allocator, node, owner) else null,
        .release = releaseArray,
        .private_data = owner,
    };
    return array;
}

/// The 64-bit copy of an offsets buffer, in the block that the array owns.
fn widenOffsets(allocator: std.mem.Allocator, offsets: []const i32) AssembleError![]i64 {
    const wide = try allocator.alignedAlloc(i64, .@"64", offsets.len);
    for (wide, offsets) |*item, value| item.* = value;
    return wide;
}

/// Creates the dictionary array of a dictionary node, which holds `dict_len`
/// entries in the offsets and bytes that `adoptLeaf` set.
fn describeDictionary(allocator: std.mem.Allocator, node: *const Node, owner: *BlockOwner) AssembleError!*arrow.Array {
    const array = try allocator.create(arrow.Array);
    const buffers = try allocator.alloc(?*const anyopaque, 3);
    buffers[0] = null;
    buffers[1] = @ptrCast(node.dict_offsets.ptr);
    buffers[2] = @ptrCast(node.dict_values.ptr);
    array.* = .{
        .length = @intCast(node.dict_len),
        .null_count = 0,
        .n_buffers = 3,
        .buffers = buffers.ptr,
        .release = releaseArray,
        .private_data = owner,
    };
    return array;
}

/// The buffers of a node's array. A null array has none, not even a bitmap.
fn bufferCount(node: *const Node) usize {
    return switch (node.kind) {
        .structure => 1,
        .list, .map => 2,
        .primitive => if (node.value == .unknown) 0 else if (node.view) 4 else if (isByteArray(node)) 3 else 2,
    };
}

// --- Filling ---

fn fill(plan: *Plan, root: *Node, rows: usize) AssembleError!void {
    root.len = rows;
    for (root.children) |child| {
        if (child.flat and plan.by_column) {
            try copyFlat(plan, child, rows);
        } else if (plan.by_column) {
            try fillNested(plan, child, 0, 0, rows);
        } else {
            for (0..rows) |_| try visit(plan.columns, child);
        }
    }
    for (plan.columns) |column| if (column.entry != column.entry_end or column.slot != column.slot_end) return error.InvalidMetadata;
}

/// Fills a node of a field with repeated nodes, from the levels of its leaves,
/// without visiting values one at a time. The node has `rows` instances, one for
/// each instance of its context: a record of the root, or an element of the
/// enclosing list. An instance of the context starts at an entry whose
/// repetition level is at most `context_rep` and whose definition level is at
/// least `context_def`. Entries below that definition level belong to a null
/// ancestor and start no instance.
///
/// An instance is null where its level is below the node's. That of a node that is not
/// nullable is so only inside a null struct, whose level the node shares.
///
/// A struct's validity and a list's offsets come from the entries of its first
/// leaf, one pass each. A list's element count is the number of entries that
/// start an element, so its element instances are the next context. A primitive
/// has one slot per instance of its context, so its slots are copied as runs.
fn fillNested(plan: *Plan, node: *Node, context_rep: u16, context_def: u16, rows: usize) AssembleError!void {
    node.len = rows;
    // A leaf's null count comes from its values: `carve` clears it, and an adopted leaf keeps its own.
    if (node.kind != .primitive) node.nulls = 0;
    switch (node.kind) {
        .structure => {
            if (node.first_leaf == node.leaf_end) {
                // A group without leaves has no levels to take validity from.
                if (rows > 0) return error.InvalidMetadata;
                return;
            }
            try structRows(plan, node, context_rep, context_def, rows);
            for (node.children) |child| try fillNested(plan, child, context_rep, context_def, rows);
        },
        .list, .map => {
            const elements = try listRows(plan, node, context_rep, context_def, rows);
            try fillNested(plan, node.children[0], context_rep + 1, node.definition + 1, elements);
        },
        .primitive => try primitiveRows(plan, node, rows),
    }
}

/// The definition and repetition levels of the entry at `entry`, whose value
/// slot is `slot`. A flat leaf has no repetition levels, and without definition
/// levels its slots give them.
fn levelsAt(column: LeafWindow, entry: usize, slot: usize) struct { definition: u16, repetition: u16 } {
    const batch = column.batch;
    const definition: u16 = if (batch.definitionLevels()) |levels| levels[entry] else if (batch.max_definition_level == 0) 0 else @intFromBool(!batch.isNull(slot));
    const repetition: u16 = if (batch.repetitionLevels()) |levels| levels[entry] else 0;
    return .{ .definition = definition, .repetition = repetition };
}

/// Sets the validity of a struct over `rows` instances from the entries of its
/// first leaf, and checks that a null struct holds no value in any leaf below it.
fn structRows(plan: *Plan, node: *Node, context_rep: u16, context_def: u16, rows: usize) AssembleError!void {
    const column = plan.columns[node.first_leaf];
    if (node.validity.len * 8 < rows) return error.InvalidMetadata;
    var row: usize = 0;
    var nulls: usize = 0;
    var instances = Instances.init(column, context_rep, context_def) orelse return structRowsBySlot(plan, node, context_rep, context_def, rows);
    while (instances.next()) |step| {
        const valid = bits.atLeast(step.definitions, node.definition);
        const missing = @popCount(step.starts & ~valid);
        const count = @popCount(step.starts);
        if (count > rows - row) return error.InvalidMetadata;
        bits.store(node.validity, row, bits.pack(valid, step.starts), count);
        nulls += missing;
        row += count;
    }
    if (row != rows) return error.InvalidMetadata;
    node.nulls = nulls;
    if (nulls == 0) return;
    for (plan.columns[node.first_leaf..node.leaf_end]) |leaf| {
        try checkNullRows(leaf, node, context_rep, context_def, rows);
    }
}

/// Walks the entries of a leaf a block at a time, and marks those that start an
/// instance of the node that the leaf lies under.
const Instances = struct {
    definitions: []const u16,
    repetitions: ?[]const u16,
    context_rep: u16,
    context_def: u16,

    const Step = struct {
        definitions: []const u16,
        /// The entries' repetition levels, or null when the leaf has none.
        repetitions: ?[]const u16,
        /// The entries that start an instance.
        starts: u64,
    };

    /// Null when the leaf keeps no definition levels, so its slots give them.
    fn init(column: LeafWindow, context_rep: u16, context_def: u16) ?Instances {
        const definitions = column.batch.definitionLevels() orelse return null;
        const repetitions = column.batch.repetitionLevels();
        return .{
            .definitions = definitions[column.entry..column.entry_end],
            .repetitions = if (repetitions) |all| all[column.entry..column.entry_end] else null,
            .context_rep = context_rep,
            .context_def = context_def,
        };
    }

    fn next(instances: *Instances) ?Step {
        const count = @min(bits.level_block, instances.definitions.len);
        if (count == 0) return null;
        const definitions = instances.definitions[0..count];
        instances.definitions = instances.definitions[count..];
        var starts = bits.atLeast(definitions, instances.context_def);
        var step: Step = .{ .definitions = definitions, .repetitions = null, .starts = undefined };
        if (instances.repetitions) |all| {
            step.repetitions = all[0..count];
            instances.repetitions = all[count..];
            starts &= bits.atMost(all[0..count], instances.context_rep);
        }
        step.starts = starts;
        return step;
    }
};

/// `structRows` for a leaf without definition levels.
fn structRowsBySlot(plan: *Plan, node: *Node, context_rep: u16, context_def: u16, rows: usize) AssembleError!void {
    const column = plan.columns[node.first_leaf];
    var row: usize = 0;
    var nulls: usize = 0;
    var slot = column.slot;
    for (column.entry..column.entry_end) |entry| {
        const level = levelsAt(column, entry, slot);
        if (level.repetition <= context_rep and level.definition >= context_def) {
            if (row == rows) return error.InvalidMetadata;
            const valid = level.definition >= node.definition;
            bits.set(node.validity, row, valid);
            nulls += @intFromBool(!valid);
            row += 1;
        }
        slot += @intFromBool(level.definition >= column.batch.element_definition_level);
    }
    if (row != rows) return error.InvalidMetadata;
    node.nulls = nulls;
    if (nulls == 0) return;
    for (plan.columns[node.first_leaf..node.leaf_end]) |leaf| {
        try checkNullRows(leaf, node, context_rep, context_def, rows);
    }
}

/// Checks that `column` holds no value at the rows where the struct `node` is
/// null: each such row has a definition level below the struct's.
fn checkNullRows(column: LeafWindow, node: *const Node, context_rep: u16, context_def: u16, rows: usize) AssembleError!void {
    var row: usize = 0;
    if (Instances.init(column, context_rep, context_def)) |walk| {
        var instances = walk;
        while (instances.next()) |step| {
            const count = @popCount(step.starts);
            if (count > rows - row) return error.InvalidMetadata;
            // An instance whose level reaches the struct's must be one where it is not null.
            const reached = bits.pack(bits.atLeast(step.definitions, node.definition), step.starts);
            if (reached & ~bits.load64(node.validity, row) != 0) return error.InvalidMetadata;
            row += count;
        }
        return if (row != rows) error.InvalidMetadata;
    }
    var slot = column.slot;
    for (column.entry..column.entry_end) |entry| {
        const level = levelsAt(column, entry, slot);
        if (level.repetition <= context_rep and level.definition >= context_def) {
            if (row == rows) return error.InvalidMetadata;
            if (!bits.get(node.validity, row) and level.definition >= node.definition) return error.InvalidMetadata;
            row += 1;
        }
        slot += @intFromBool(level.definition >= column.batch.element_definition_level);
    }
    if (row != rows) return error.InvalidMetadata;
}

/// Sets the validity and offsets of a list or map over `rows` instances from the
/// entries of its first leaf, and returns its element count. Each element of
/// the list starts with an entry at the list's repetition level plus one, at or
/// above the definition level where the list has an element.
fn listRows(plan: *Plan, node: *Node, context_rep: u16, context_def: u16, rows: usize) AssembleError!usize {
    const column = plan.columns[node.first_leaf];
    if (node.validity.len * 8 < rows or node.offsets.len < rows + 1) return error.InvalidMetadata;
    const element_def = node.definition + 1;
    var row: usize = 0;
    var nulls: usize = 0;
    var elements: usize = 0;
    // A leaf below a list is repeated, so it keeps both kinds of level.
    var instances = Instances.init(column, context_rep, context_def) orelse return error.InvalidMetadata;
    while (instances.next()) |step| {
        const repetitions = step.repetitions orelse return error.InvalidMetadata;
        const valid = bits.atLeast(step.definitions, node.definition);
        const starts_element = bits.atMost(repetitions, context_rep + 1) & bits.atLeast(step.definitions, element_def);
        const missing = @popCount(step.starts & ~valid);
        const count = @popCount(step.starts);
        if (count > rows - row) return error.InvalidMetadata;
        const total = elements + @popCount(starts_element);
        if (total > std.math.maxInt(i32)) return error.OffsetOverflow;
        bits.store(node.validity, row, bits.pack(valid, step.starts), count);
        nulls += missing;
        // A list begins at the elements that start before it.
        var starts = step.starts;
        while (starts != 0) : (starts &= starts - 1) {
            const before = starts_element & ((starts & (~starts +% 1)) - 1);
            node.offsets[row] = @intCast(elements + @popCount(before));
            row += 1;
        }
        elements = total;
    }
    // Every element lies in a list, so none starts before the first.
    if (rows > 0 and row > 0 and node.offsets[0] != 0) return error.InvalidMetadata;
    if (row != rows) return error.InvalidMetadata;
    node.offsets[rows] = std.math.cast(i32, elements) orelse return error.OffsetOverflow;
    node.offsets_used = rows + 1;
    node.nulls = nulls;
    return elements;
}

/// Copies the slots of a primitive node over `rows` instances of its context.
/// A leaf below a repeated node has one slot per element, nulls included, so
/// its slot range is its instances.
fn primitiveRows(plan: *Plan, node: *Node, rows: usize) AssembleError!void {
    const column = &plan.columns[node.first_leaf];
    if (column.slot_end - column.slot != rows) return error.InvalidMetadata;
    if (adopts(plan, node)) {
        // An adopted leaf's buffers are its window's own, set up by `carve`; copying would copy them onto themselves.
        column.entry = column.entry_end;
        column.slot = column.slot_end;
        return;
    }
    if (rows == 0) {
        // Nothing to copy; a byte array still needs its single zero offset.
        node.offsets_used = if (isByteArray(node)) 1 else 0;
        if (isByteArray(node)) node.offsets[0] = 0;
        column.entry = column.entry_end;
        column.slot = column.slot_end;
        return;
    }
    try copySlots(node, column.*, rows);
    column.entry = column.entry_end;
    column.slot = column.slot_end;
}

/// Fills a flat node of `rows` records from its leaves, one run per leaf. A
/// struct's validity comes from its first leaf's definition levels, and a
/// leaf's own validity from its slots, so a leaf under a null struct is null
/// as well. Struct validity is computed before the leaves below it are consumed.
fn copyFlat(plan: *Plan, node: *Node, rows: usize) AssembleError!void {
    node.len = rows;
    if (node.first_leaf == node.leaf_end) {
        // A group without leaves has no level entries to take validity from.
        if (rows > 0) return error.InvalidMetadata;
        return;
    }
    if (node.kind == .primitive) {
        const column = &plan.columns[node.first_leaf];
        if (adopts(plan, node)) {
            // Adopted leaves were set up by `carve`; only their levels are consumed.
            column.entry = column.entry_end;
            column.slot = column.slot_end;
            return;
        }
        return copyLeaf(node, column, rows);
    }
    try structValidity(node, plan.columns[node.first_leaf], rows);
    if (node.nulls != 0) try checkNullSpan(plan, node, rows);
    for (node.children) |child| try copyFlat(plan, child, rows);
}

/// Sets the validity bits of a struct from the definition levels of `column`,
/// its first leaf: a record is valid where the level reaches the struct's own.
fn structValidity(node: *Node, column: LeafWindow, rows: usize) AssembleError!void {
    if (column.entry_end - column.entry != rows or column.slot_end - column.slot != rows) return error.InvalidMetadata;
    if (node.validity.len * 8 < rows) return error.InvalidMetadata;
    if (node.definition == 0) {
        bits.fill(node.validity, 0, rows, true);
        node.nulls = 0;
        return;
    }
    var present: usize = 0;
    var row: usize = 0;
    while (row < rows) : (row += bits.level_block) {
        const count = @min(bits.level_block, rows - row);
        const valid = rowsReaching(node.definition, column, row, count);
        bits.store(node.validity, row, valid, count);
        present += @popCount(valid);
    }
    node.nulls = rows - present;
}

/// Which of the `count` records from `row` on have a level of at least `definition` in
/// `column`, a flat leaf: bit `i` for record `row + i`. `definition` is over 0, and `count` at
/// most 64.
fn rowsReaching(definition: u16, column: LeafWindow, row: usize, count: usize) u64 {
    const batch = column.batch;
    if (batch.definitionLevels()) |levels| return bits.atLeast(levels[column.entry + row ..][0..count], definition);
    // Without a level stream the leaf's definition is 0 or 1, and its validity bits give it.
    if (definition > batch.max_definition_level) return 0;
    const all = @as(u64, std.math.maxInt(u64)) >> @intCast(64 - count);
    return if (batch.null_slots == 0) all else all & bits.load64(batch.validity_bits.items, column.slot + row);
}

/// Where the struct `node` is null, every leaf below it must sit below the
/// struct's definition level, which `visit` requires when it nulls a struct.
fn checkNullSpan(plan: *const Plan, node: *const Node, rows: usize) AssembleError!void {
    for (plan.columns[node.first_leaf..node.leaf_end]) |column| {
        var row: usize = 0;
        while (row < rows) : (row += bits.level_block) {
            const reached = rowsReaching(node.definition, column, row, @min(bits.level_block, rows - row));
            if (reached & ~bits.load64(node.validity, row) != 0) return error.InvalidMetadata;
        }
    }
}

/// Copies one leaf of `rows` records: its validity bits, then its values. Null
/// slots of the source hold zero, an empty byte array, or zero bytes, which
/// are the values of null records, so the runs need no correction. Decimals
/// and INT96 values are converted from their bytes, so they write null slots
/// as zero and check only the valid ones.
fn copyLeaf(node: *Node, column: *LeafWindow, rows: usize) AssembleError!void {
    if (column.entry_end - column.entry != rows or column.slot_end - column.slot != rows) return error.InvalidMetadata;
    defer {
        column.entry = column.entry_end;
        column.slot = column.slot_end;
    }
    try copySlots(node, column.*, rows);
}

/// Copies the `rows` value slots of `column` into `node`: the slot range that
/// `copyLeaf` copies, for a leaf whose slots are its rows.
fn copySlots(node: *Node, column: LeafWindow, rows: usize) AssembleError!void {
    const batch = column.batch;
    node.len = rows;
    if (batch.null_slots != 0) {
        bits.copy(node.validity, 0, batch.validity_bits.items, column.slot, rows);
        node.nulls = rows - bits.count(node.validity, 0, rows);
    }
    switch (node.value) {
        .boolean => bits.copy(node.values, 0, batch.value_bytes.items, column.slot, rows),
        .binary, .utf8 => try copyVariable(node, column, rows),
        .fixed => {
            const width = node.width;
            const from = column.slot * width;
            if (batch.value_bytes.items.len < from + rows * width) return error.InvalidMetadata;
            @memcpy(node.values[0 .. rows * width], batch.value_bytes.items[from..][0 .. rows * width]);
        },
        .decimal => switch (node.physical) {
            .int32 => try copyDecimal(.int32, node, column, rows),
            .int64 => try copyDecimal(.int64, node, column, rows),
            else => if (batch.physical_type == .fixed_len_byte_array and batch.type_length >= 1 and batch.type_length <= 8)
                try copyDecimalWindow(node, column, rows)
            else
                try copyDecimal(.bytes, node, column, rows),
        },
        .int96 => try copyInt96(node, column, rows),
        .int8 => try copyNarrow(i8, node, column, rows),
        .uint8 => try copyNarrow(u8, node, column, rows),
        .int16 => try copyNarrow(i16, node, column, rows),
        .uint16 => try copyNarrow(u16, node, column, rows),
        .unknown => try copyUnknown(node, column, rows),
    }
}

/// Copies `rows` slots of an UNKNOWN leaf. Each must be null: the column stores no values.
fn copyUnknown(node: *Node, column: LeafWindow, rows: usize) AssembleError!void {
    const batch = column.batch;
    for (0..rows) |row| if (!batch.isNull(column.slot + row)) return error.InvalidMetadata;
    node.nulls = rows;
}

/// Copies the offsets of `rows` byte-array values rebased to zero, then their bytes in one run.
fn copyVariable(node: *Node, column: LeafWindow, rows: usize) AssembleError!void {
    const batch = column.batch;
    if (batch.offsets.items.len < column.slot_end + 1) return error.InvalidMetadata;
    const source = batch.offsets.items[column.slot .. column.slot + rows + 1];
    const base = source[0];
    const end = source[rows];
    if (end - base > std.math.maxInt(i32)) return error.OffsetOverflow;
    if (batch.bytes.items.len < end) return error.InvalidMetadata;
    for (node.offsets[0..source.len], source) |*out, offset| out.* = @intCast(offset - base);
    @memcpy(node.values[0 .. end - base], batch.bytes.items[base..end]);
    node.offsets_used = rows + 1;
    node.used = end - base;
}

/// Where the source of a decimal is stored.
const DecimalSource = enum { int32, int64, bytes };

/// One decimal value from `slot` of `batch`.
fn decimalAt(comptime source: DecimalSource, batch: *const reader_mod.ColumnChunk, slot: usize) AssembleError!i128 {
    return switch (source) {
        .int32 => @as(i128, std.mem.readInt(i32, batch.value_bytes.items[slot * 4 ..][0..4], .little)),
        .int64 => @as(i128, std.mem.readInt(i64, batch.value_bytes.items[slot * 8 ..][0..8], .little)),
        .bytes => try decimalToI128(batch.byteArray(slot)),
    };
}

fn copyDecimal(comptime source: DecimalSource, node: *Node, column: LeafWindow, rows: usize) AssembleError!void {
    const batch = column.batch;
    if (source != .bytes) {
        // A null slot holds zero, which widens to zero, so every slot is converted alike.
        const T = if (source == .int32) i32 else i64;
        const size = @sizeOf(T);
        const values = batch.value_bytes.items;
        if (values.len < (column.slot + rows) * size) return error.InvalidMetadata;
        const slots = values[column.slot * size ..][0 .. rows * size];
        for (0..rows) |row| writeWide(node.values[row * 16 ..][0..16], std.mem.readInt(T, slots[row * size ..][0..size], .little));
        return;
    }
    for (0..rows) |row| {
        const out = node.values[row * 16 ..][0..16];
        if (batch.isNull(column.slot + row)) {
            @memset(out, 0);
            continue;
        }
        bits.storeAs(i128, out, std.mem.nativeToLittle(i128, try decimalAt(source, batch, column.slot + row)));
    }
}

/// Writes a value of at most 64 bits as a decimal of 128, in two words.
inline fn writeWide(out: *[16]u8, value: i64) void {
    std.mem.writeInt(i64, out[0..8], value, .little);
    std.mem.writeInt(i64, out[8..16], value >> 63, .little);
}

/// Copies decimals stored as fixed-width values of 1 to 8 bytes: one load per
/// value. A value whose 8-byte window would pass the buffer takes the general
/// conversion. A null slot holds zeros, which convert to zero.
noinline fn copyDecimalWindow(node: *Node, column: LeafWindow, rows: usize) AssembleError!void {
    const batch = column.batch;
    const width: usize = batch.type_length;
    const values = batch.value_bytes.items;
    if (values.len < (column.slot + rows) * width) return error.InvalidMetadata;
    // The slots whose window lies inside the buffer.
    const windows = if (values.len < 8) 0 else (values.len - 8) / width + 1;
    const loaded = @min(rows, windows -| column.slot);
    for (0..loaded) |row| {
        const window = values[(column.slot + row) * width ..][0..8];
        writeWide(node.values[row * 16 ..][0..16], decimalWindow(window, width));
    }
    for (loaded..rows) |row| {
        const value = try decimalToI128(batch.byteArray(column.slot + row));
        bits.storeAs(i128, node.values[row * 16 ..][0..16], std.mem.nativeToLittle(i128, value));
    }
}

fn copyInt96(node: *Node, column: LeafWindow, rows: usize) AssembleError!void {
    const batch = column.batch;
    for (0..rows) |row| {
        const out = node.values[row * 8 ..][0..8];
        if (batch.isNull(column.slot + row)) {
            @memset(out, 0);
            continue;
        }
        const value = try int96ToUnixNanos(batch.value_bytes.items[(column.slot + row) * 12 ..][0..12].*);
        std.mem.writeInt(i64, out, value, .little);
    }
}

/// Narrows the INT32 values of `column` to `T`, which must hold each of them.
/// A null slot holds zero, which narrows to zero, so every slot is converted alike.
fn copyNarrow(comptime T: type, node: *Node, column: LeafWindow, rows: usize) AssembleError!void {
    const value_bytes = column.batch.value_bytes.items;
    if (value_bytes.len < (column.slot + rows) * 4) return error.InvalidMetadata;
    const source = value_bytes[column.slot * 4 ..][0 .. rows * 4];
    const out: []T = @as([*]T, @ptrCast(@alignCast(node.values.ptr)))[0..rows];
    if (!narrowInt32(T, out, source)) return error.InvalidArray;
}

/// Narrows the little-endian INT32 values of `source` to `out`, and reports
/// whether every value fits `T`. A value fits when, shifted by the midpoint of
/// a signed `T`'s range, its bits above `T` are zero. Groups of eight values
/// are narrowed and checked as vectors; the remaining values take a scalar loop.
fn narrowInt32(comptime T: type, out: []T, source: []const u8) bool {
    const lanes = 8;
    const Words = @Vector(lanes, u32);
    const Unsigned = @Int(.unsigned, @bitSizeOf(T));
    const bias: u32 = if (@typeInfo(T).int.signedness == .signed) 1 << (@bitSizeOf(T) - 1) else 0;
    const bias_words: Words = @splat(bias);
    const shift: Words = @splat(@bitSizeOf(T));
    var outside: Words = @splat(0);
    var i: usize = 0;
    while (i + lanes <= out.len) : (i += lanes) {
        const words: Words = @as(*align(1) const Words, @ptrCast(source[i * 4 ..].ptr)).*;
        const narrow: @Vector(lanes, T) = @bitCast(@as(@Vector(lanes, Unsigned), @truncate(words)));
        out[i..][0..lanes].* = narrow;
        outside |= (words +% bias_words) >> shift;
    }
    var fits = @reduce(.Or, outside) == 0;
    while (i < out.len) : (i += 1) {
        const value: u32 = @bitCast(std.mem.readInt(i32, source[i * 4 ..][0..4], .little));
        const low: Unsigned = @truncate(value);
        out[i] = @bitCast(low);
        fits = fits and (value +% bias) >> @bitSizeOf(T) == 0;
    }
    return fits;
}

/// Appends one record of `node` from the leaf cursors `columns`. Every leaf
/// below `node` advances exactly as far as the record consumes it.
fn visit(columns: []LeafWindow, node: *Node) AssembleError!void {
    if (node.first_leaf == node.leaf_end) return appendValidity(node, true);
    const span = columns[node.first_leaf..node.leaf_end];
    const first = &columns[node.first_leaf];
    const definition = try first.definition();
    if (definition < node.definition) {
        if (!node.nullable) return error.InvalidMetadata;
        try appendNull(node);
        for (span) |*column| {
            if (try column.definition() >= node.definition) return error.InvalidMetadata;
            try column.advance();
        }
        return;
    }
    try appendValidity(node, true);
    switch (node.kind) {
        .structure => for (node.children) |child| try visit(columns, child),
        .list, .map => {
            if (definition == node.definition) {
                for (span) |*column| {
                    if (try column.definition() != definition) return error.InvalidMetadata;
                    try column.advance();
                }
            } else while (true) {
                try visit(columns, node.children[0]);
                if (first.entry == first.entry_end or first.batch.rep_levels.items[first.entry] <= node.repetition) break;
            }
            try appendOffset(node, node.children[0].len);
        },
        .primitive => {
            try appendValue(node, first);
            try first.advance();
        },
    }
}

fn appendValidity(node: *Node, valid: bool) AssembleError!void {
    if (node.len >= std.math.maxInt(i32)) return error.OffsetOverflow;
    if (node.len / 8 >= node.validity.len) return error.InvalidMetadata;
    bits.set(node.validity, node.len, valid);
    node.len += 1;
    node.nulls += @intFromBool(!valid);
}

fn appendNull(node: *Node) AssembleError!void {
    try appendValidity(node, false);
    switch (node.kind) {
        .structure => for (node.children) |child| try appendNull(child),
        .list, .map => try appendOffset(node, node.children[0].len),
        .primitive => if (isBool(node)) {
            // The bit stays clear.
        } else if (isByteArray(node)) {
            try appendOffset(node, node.used);
        } else {
            @memset(try takeValues(node, node.width), 0);
        },
    }
}

fn appendOffset(node: *Node, value: usize) AssembleError!void {
    if (node.offsets_used >= node.offsets.len) return error.InvalidMetadata;
    node.offsets[node.offsets_used] = std.math.cast(i32, value) orelse return error.OffsetOverflow;
    node.offsets_used += 1;
}

fn takeValues(node: *Node, count: usize) AssembleError![]u8 {
    const end = std.math.add(usize, node.used, count) catch return error.InvalidMetadata;
    if (end > node.values.len) return error.InvalidMetadata;
    const out = node.values[node.used..end];
    node.used = end;
    return out;
}

/// Appends the value at the slot of `column`, which is the leaf of primitive `node`.
fn appendValue(node: *Node, column: *const LeafWindow) AssembleError!void {
    const batch = column.batch;
    const slot = column.slot;
    if (slot >= column.slot_end) return error.InvalidMetadata;
    switch (node.value) {
        .boolean => {
            if ((node.len - 1) / 8 >= node.values.len) return error.InvalidMetadata;
            bits.set(node.values, node.len - 1, batch.boolean(slot));
        },
        .binary, .utf8 => {
            const value = batch.byteArray(slot);
            if (value.len > std.math.maxInt(i32) - node.used) return error.OffsetOverflow;
            @memcpy(try takeValues(node, value.len), value);
            try appendOffset(node, node.used);
        },
        .fixed => {
            const bytes = batch.value_bytes.items[slot * node.width ..][0..node.width];
            @memcpy(try takeValues(node, node.width), bytes);
        },
        .decimal => {
            const out = try takeValues(node, 16);
            const value: i128 = switch (node.physical) {
                .int32 => try decimalAt(.int32, batch, slot),
                .int64 => try decimalAt(.int64, batch, slot),
                else => try decimalAt(.bytes, batch, slot),
            };
            bits.storeAs(i128, out[0..16], std.mem.nativeToLittle(i128, value));
        },
        .int96 => {
            const value = try int96ToUnixNanos(batch.value_bytes.items[slot * 12 ..][0..12].*);
            std.mem.writeInt(i64, (try takeValues(node, 8))[0..8], value, .little);
        },
        .int8 => try appendNarrow(i8, node, batch, slot),
        .uint8 => try appendNarrow(u8, node, batch, slot),
        .int16 => try appendNarrow(i16, node, batch, slot),
        .uint16 => try appendNarrow(u16, node, batch, slot),
        .unknown => return error.InvalidMetadata,
    }
}

fn appendNarrow(comptime T: type, node: *Node, batch: *const reader_mod.ColumnChunk, slot: usize) AssembleError!void {
    const value = std.mem.readInt(i32, batch.value_bytes.items[slot * 4 ..][0..4], .little);
    const narrow = std.math.cast(T, value) orelse return error.InvalidArray;
    std.mem.writeInt(T, (try takeValues(node, @sizeOf(T)))[0..@sizeOf(T)], narrow, .little);
}

// --- Node facts ---

fn isBool(node: *const Node) bool {
    return node.value == .boolean;
}

/// Whether `node` is a byte-array value with offsets and bytes. A dictionary
/// node exports int32 indices instead, so it is not one.
fn isByteArray(node: *const Node) bool {
    return (node.value == .binary or node.value == .utf8) and !node.dictionary;
}

/// Marks each node whose subtree repeats nothing: no node in it has a
/// repetition level. Returns whether `node` is such a node.
fn markFlat(node: *Node) bool {
    var flat = node.repetition == 0;
    for (node.children) |child| {
        if (!markFlat(child)) flat = false;
    }
    node.flat = flat;
    return flat;
}

/// Numbers the leaves whose values an export can adopt, storing each one's
/// position on its node and its leaf index in `list`.
fn markAdoptable(node: *Node, list: []usize, count: *usize) void {
    if (node.kind != .primitive) {
        for (node.children) |child| markAdoptable(child, list, count);
        return;
    }
    if (node.first_leaf == node.leaf_end) return;
    switch (node.value) {
        .boolean, .binary, .utf8, .fixed => {
            node.adopt = count.*;
            list[count.*] = node.first_leaf;
            count.* += 1;
        },
        .decimal, .int96, .int8, .uint8, .int16, .uint16, .unknown => {},
    }
}

/// Entries of `node`: the rows of the root, or the entries of its first leaf.
fn entriesOf(plan: *const Plan, node: *const Node, is_root: bool, rows: usize) usize {
    if (is_root) return rows;
    if (node.first_leaf == node.leaf_end) return 0;
    const column = plan.columns[node.first_leaf];
    return column.entry_end - column.entry;
}

/// Bytes of the byte-array slots that `node`'s leaf covers.
fn valueBytes(plan: *const Plan, node: *const Node) AssembleError!usize {
    if (node.first_leaf == node.leaf_end) return 0;
    const column = plan.columns[node.first_leaf];
    if (column.slot_end == column.slot) return 0;
    const offsets = column.batch.offsets.items;
    if (offsets.len < column.slot_end + 1) return error.InvalidMetadata;
    const start = offsets[column.slot];
    const end = offsets[column.slot_end];
    if (end < start) return error.InvalidMetadata;
    if (end - start > std.math.maxInt(i32)) return error.OffsetOverflow;
    return end - start;
}

fn checkColumn(column: LeafWindow) AssembleError!void {
    if (column.entry > column.entry_end or column.entry_end > column.batch.len or column.slot > column.slot_end or column.slot_end > column.batch.value_count) return error.InvalidMetadata;
}

// --- Plan construction ---

/// Numbers the leaves of `node`'s subtree from `next` on, in order.
fn numberLeaves(node: *Node, next: *usize) void {
    node.first_leaf = next.*;
    if (node.kind == .primitive) next.* += 1;
    for (node.children) |child| numberLeaves(child, next);
    node.leaf_end = next.*;
}

/// Drops the children of structs below `node` that have no leaf in `selected`.
fn prune(node: *Node, selected: []const bool) AssembleError!void {
    var kept: usize = 0;
    for (node.children) |child| {
        if (std.mem.indexOfScalar(bool, selected[child.first_leaf..child.leaf_end], true) == null) continue;
        try prune(child, selected);
        node.children[kept] = child;
        kept += 1;
    }
    // Arrow has no map without its keys or its values.
    if (node.kind == .map and node.children[0].children.len != 2) return error.UnsupportedNesting;
    node.children = node.children[0..kept];
}

fn collectLeaves(node: *const Node, columns: []usize, leaves: []*const Node) void {
    if (node.kind == .primitive) {
        if (node.first_leaf != node.leaf_end) {
            columns[node.first_leaf] = node.column;
            leaves[node.first_leaf] = node;
        }
        return;
    }
    for (node.children) |child| collectLeaves(child, columns, leaves);
}

/// Checks that every value of a UTF-8 leaf in `column` is valid UTF-8, in one
/// pass over its bytes.
fn checkUtf8(column: LeafWindow) AssembleError!void {
    if (column.slot == column.slot_end) return;
    const batch = column.batch;
    if (batch.offsets.items.len < column.slot_end + 1) return error.InvalidMetadata;
    const offsets = batch.offsets.items[column.slot .. column.slot_end + 1];
    const start = offsets[0];
    const end = offsets[offsets.len - 1];
    if (end < start or batch.bytes.items.len < end) return error.InvalidMetadata;
    try checkCharacters(batch.bytes.items[start..end], offsets[0 .. offsets.len - 1]);
}

/// Checks that values which lie side by side in `bytes` are valid UTF-8. The bytes are, and no
/// value starts at a continuation byte, so each is a sequence of whole characters. `starts`
/// has the offset of each value, from that of the first byte on.
fn checkCharacters(bytes: []const u8, starts: []const u32) AssembleError!void {
    // Every byte of ASCII is a character.
    if (bits.isAscii(bytes)) return;
    if (!bits.isUtf8(bytes)) return error.InvalidArray;
    for (starts) |start| {
        const at = start - starts[0];
        if (at < bytes.len and bytes[at] & 0xc0 == 0x80) return error.InvalidArray;
    }
}

fn parseNode(allocator: std.mem.Allocator, schema: []const metadata.SchemaNode, index: *usize, column: *usize, parent_def: u16, parent_rep: u16, root: bool) AssembleError!*Node {
    if (index.* >= schema.len) return error.InvalidSchema;
    const source = schema[index.*];
    if (std.mem.indexOfScalar(u8, source.name, 0) != null) return error.InvalidArray;
    index.* += 1;
    const nullable = !root and source.repetition == .optional;
    const repeated = !root and source.repetition == .repeated;
    const definition = parent_def + @as(u16, @intFromBool(nullable or repeated));
    const repetition = parent_rep + @as(u16, @intFromBool(repeated));
    const node = try allocator.create(Node);
    node.* = .{ .name = source.name, .format = "", .nullable = nullable, .definition = definition, .repetition = repetition, .first_leaf = column.*, .leaf_end = column.*, .kind = .primitive };
    if (source.isGroup()) {
        const annotation = source.logical_type;
        const list = if (annotation) |a| a == .list else source.converted_type == .list;
        const map = if (annotation) |a| a == .map else source.converted_type == .map;
        node.kind = if (list) .list else if (map) .map else .structure;
        node.format = if (list) "+l" else if (map) "+m" else "+s";
        // An annotation that names a physical meaning reads the group as a struct.
        if (annotation) |value| switch (value) {
            .unrecognized, .variant, .geometry, .geography, .file => {},
            else => if (!list and !map) return error.UnsupportedLogicalType,
        };
        if (list or map) {
            if (source.num_children != 1 or index.* >= schema.len) return error.UnsupportedNesting;
            const wrapper = schema[index.*];
            if (wrapper.repetition != .repeated or !wrapper.isGroup() or wrapper.num_children != (if (map) @as(u32, 2) else 1)) return error.UnsupportedNesting;
            node.children = try allocator.alloc(*Node, 1);
            if (list) {
                index.* += 1;
                node.children[0] = try parseNode(allocator, schema, index, column, definition + 1, repetition + 1, false);
            } else {
                node.children[0] = try parseNode(allocator, schema, index, column, definition, repetition, false);
                if (node.children[0].children[0].nullable) return error.InvalidSchema;
                node.children[0].name = "entries";
                node.children[0].children[0].name = "key";
                node.children[0].children[1].name = "value";
            }
        } else {
            node.children = try allocator.alloc(*Node, source.num_children);
            for (node.children) |*child| child.* = try parseNode(allocator, schema, index, column, definition, repetition, false);
        }
    } else {
        node.column = column.*;
        try primitiveFormat(allocator, source, node);
        column.* += 1;
    }
    node.leaf_end = column.*;
    return node;
}

fn primitiveFormat(allocator: std.mem.Allocator, source: metadata.SchemaNode, node: *Node) AssembleError!void {
    const physical = source.physical_type orelse return error.InvalidSchema;
    node.width = switch (physical) {
        .boolean, .byte_array => 0,
        .int32, .float => 4,
        .int64, .double => 8,
        .int96 => 8,
        .fixed_len_byte_array => std.math.cast(usize, source.type_length orelse return error.InvalidSchema) orelse return error.InvalidSchema,
        else => return error.UnsupportedType,
    };
    node.format = switch (physical) {
        .boolean => "b",
        .int32 => "i",
        .int64 => "l",
        .float => "f",
        .double => "g",
        .int96 => "tsn:",
        .byte_array => "z",
        .fixed_len_byte_array => try std.fmt.allocPrint(allocator, "w:{d}", .{node.width}),
        else => return error.UnsupportedType,
    };
    var annotation = source.logical_type;
    if (annotation == null) if (source.converted_type) |converted| {
        annotation = switch (converted) {
            .utf8 => .string,
            .date => .date,
            .decimal => .{ .decimal = .{ .precision = source.precision orelse return error.InvalidSchema, .scale = source.scale orelse return error.InvalidSchema } },
            .uint_8, .uint_16, .uint_32, .uint_64 => .{ .integer = .{ .bit_width = @as(u8, 8) << @intCast(compat.enumToInt(converted) - compat.enumToInt(metadata.ConvertedType.uint_8)), .signed = false } },
            .int_8, .int_16, .int_32, .int_64 => .{ .integer = .{ .bit_width = @as(u8, 8) << @intCast(compat.enumToInt(converted) - compat.enumToInt(metadata.ConvertedType.int_8)), .signed = true } },
            .time_millis => .{ .time = .{ .unit = .millis, .adjusted_to_utc = true } },
            .time_micros => .{ .time = .{ .unit = .micros, .adjusted_to_utc = true } },
            .timestamp_millis => .{ .timestamp = .{ .unit = .millis, .adjusted_to_utc = true } },
            .timestamp_micros => .{ .timestamp = .{ .unit = .micros, .adjusted_to_utc = true } },
            .@"enum" => .@"enum",
            .json => .json,
            .bson => .bson,
            else => return error.UnsupportedLogicalType,
        };
    };
    if (annotation) |value| switch (value) {
        .string, .@"enum", .json => {
            if (physical != .byte_array) return error.InvalidSchema;
            node.format = "u";
        },
        .bson => {
            if (physical != .byte_array) return error.InvalidSchema;
            node.format = "z";
        },
        .integer => |integer| {
            if (physical != (if (integer.bit_width == 64) metadata.PhysicalType.int64 else .int32)) return error.InvalidSchema;
            node.width = integer.bit_width / 8;
            node.format = switch (integer.bit_width) {
                8 => if (integer.signed) "c" else "C",
                16 => if (integer.signed) "s" else "S",
                32 => if (integer.signed) "i" else "I",
                64 => if (integer.signed) "l" else "L",
                else => return error.InvalidSchema,
            };
        },
        .date => {
            if (physical != .int32) return error.InvalidSchema;
            node.format = "tdD";
        },
        .time => |time| {
            if (physical != (if (time.unit == .millis) metadata.PhysicalType.int32 else .int64)) return error.InvalidSchema;
            node.format = switch (time.unit) {
                .millis => "ttm",
                .micros => "ttu",
                .nanos => "ttn",
            };
        },
        .timestamp => |time| {
            if (physical != .int64) return error.InvalidSchema;
            node.format = try std.fmt.allocPrint(allocator, "ts{c}:{s}", .{ @as(u8, switch (time.unit) {
                .millis => 'm',
                .micros => 'u',
                .nanos => 'n',
            }), if (time.adjusted_to_utc) "UTC" else "" });
        },
        .decimal => |decimal| {
            if (decimal.precision < 1 or decimal.precision > 38 or decimal.scale < 0 or decimal.scale > decimal.precision) return error.UnsupportedLogicalType;
            if (physical != .int32 and physical != .int64 and physical != .byte_array and physical != .fixed_len_byte_array) return error.InvalidSchema;
            node.width = 16;
            node.format = try std.fmt.allocPrint(allocator, "d:{d},{d}", .{ decimal.precision, decimal.scale });
        },
        .float16 => {
            if (physical != .fixed_len_byte_array or node.width != 2) return error.InvalidSchema;
            node.format = "e";
        },
        // A UUID on FIXED_LEN_BYTE_ARRAY(16) is the physical format already chosen.
        // An unrecognized annotation, or a UUID on another type, is ignored. VARIANT,
        // GEOMETRY, GEOGRAPHY, and FILE read their physical type.
        .uuid, .unrecognized, .variant, .geometry, .geography, .file => {},
        .unknown => {
            node.format = "n";
        },
        else => return error.UnsupportedLogicalType,
    };
    node.physical = physical;
    const is_null = if (annotation) |value| value == .unknown else false;
    node.value = if (is_null) .unknown else try valueKind(physical, node.format, node.width);
}

/// The value kind of a primitive, from its physical type, Arrow format, and width.
fn valueKind(physical: metadata.PhysicalType, format: []const u8, width: usize) AssembleError!Value {
    if (physical == .boolean) return .boolean;
    if (std.mem.startsWith(u8, format, "d:")) return .decimal;
    if (physical == .int96) return .int96;
    if (physical == .byte_array) return if (std.mem.eql(u8, format, "u")) .utf8 else .binary;
    if (width == 0) return .binary;
    if (physical == .int32 and width < 4) return switch (format[0]) {
        'c' => .int8,
        'C' => .uint8,
        's' => .int16,
        'S' => .uint16,
        else => error.UnsupportedLogicalType,
    };
    return .fixed;
}

// --- Schema export ---

/// Owns the schema tree of one export. Each exported schema holds one reference.
const SchemaOwner = struct {
    allocator: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    references: usize = 0,

    fn init(allocator: std.mem.Allocator) AssembleError!*SchemaOwner {
        const owner = try allocator.create(SchemaOwner);
        owner.* = .{ .allocator = allocator, .arena = .init(allocator) };
        return owner;
    }

    fn destroy(owner: *SchemaOwner) void {
        const allocator = owner.allocator;
        owner.arena.deinit();
        allocator.destroy(owner);
    }

    fn release(owner: *SchemaOwner) void {
        owner.references -= 1;
        if (owner.references == 0) owner.destroy();
    }
};

fn exportSchemaNode(owner: *SchemaOwner, node: *const Node) AssembleError!arrow.Schema {
    const allocator = owner.arena.allocator();
    const children = try allocator.alloc(*arrow.Schema, node.children.len);
    for (children, node.children) |*child, source| {
        child.* = try allocator.create(arrow.Schema);
        child.*.* = try exportSchemaNode(owner, source);
    }
    owner.references += 1;
    var result: arrow.Schema = .{ .format = (try allocator.dupeSentinel(u8, node.format, 0)).ptr, .name = (try allocator.dupeSentinel(u8, node.name, 0)).ptr, .flags = if (node.nullable) 2 else 0, .n_children = @intCast(children.len), .children = children.ptr, .release = releaseSchema, .private_data = owner };
    if (node.view) result.format = if (node.value == .utf8) "vu" else "vz";
    if (node.dictionary) {
        // The indices are int32, and the values are the field's own type, unordered.
        const values = try allocator.create(arrow.Schema);
        values.* = .{ .format = (try allocator.dupeSentinel(u8, node.format, 0)).ptr, .name = (try allocator.dupeSentinel(u8, "", 0)).ptr, .release = releaseSchema, .private_data = owner };
        owner.references += 1;
        result.format = "i";
        result.dictionary = values;
    }
    return result;
}

fn releaseSchema(schema: *arrow.Schema) callconv(.c) void {
    const owner: *SchemaOwner = @ptrCast(@alignCast(schema.private_data.?));
    arrow.releaseChildren(schema);
    schema.release = null;
    schema.private_data = null;
    owner.release();
}

// --- Reused buffers ---

/// Recycled storage of a stream: one block for descriptors and up to
/// `batch_limit` batches of adopted windows. Storage returned by released
/// arrays goes back here, so a steady stream allocates nothing per batch. The
/// pool lives while its stream and every array taken from it are alive, so an
/// array may outlive the stream. Once the stream closes the pool, returned
/// storage is freed instead of kept. Its state is single-threaded.
const Pool = struct {
    allocator: std.mem.Allocator,
    spare: ?[]align(64) u8 = null,
    batches: std.ArrayList(reader_mod.ColumnChunk) = .empty,
    /// Capacity of `batches`, kept as batches enter and leave so that the
    /// limits are checked without walking the pool.
    batch_bytes: u128 = 0,
    /// Most batches kept; one per adopted leaf is enough for a steady stream.
    batch_limit: usize,
    /// Most bytes of capacity the pool keeps: the stream sets it to the decode
    /// budget left after its windows, so the pool stays inside that budget.
    byte_limit: u128 = 0,
    open: bool = true,
    /// The stream, plus one for each assembled array whose block is outstanding.
    references: usize = 1,

    pub fn create(allocator: std.mem.Allocator, batch_limit: usize) error{OutOfMemory}!*Pool {
        const pool = try allocator.create(Pool);
        errdefer allocator.destroy(pool);
        pool.* = .{ .allocator = allocator, .batch_limit = batch_limit };
        try pool.batches.ensureTotalCapacity(allocator, batch_limit);
        return pool;
    }

    /// Stops recycling and frees what the pool holds now.
    pub fn close(pool: *Pool) void {
        pool.open = false;
        pool.freeStorage();
    }

    /// Drops one reference: the stream's, or an array's after its storage was given back.
    /// The pool is freed with its last reference.
    pub fn release(pool: *Pool) void {
        pool.references -= 1;
        if (pool.references == 0) {
            pool.freeStorage();
            pool.allocator.destroy(pool);
        }
    }

    pub fn freeStorage(pool: *Pool) void {
        if (pool.spare) |spare| pool.allocator.free(spare);
        pool.spare = null;
        for (pool.batches.items) |*batch| batch.deinit(pool.allocator);
        pool.batches.deinit(pool.allocator);
        pool.batches = .empty;
        pool.batch_bytes = 0;
    }

    /// Frees storage until the pool holds at most `limit` bytes of capacity.
    pub fn trimTo(pool: *Pool, limit: u128) void {
        while (pool.retainedBytes() > limit and pool.batches.items.len > 0) {
            var batch = pool.takeBatch().?;
            batch.deinit(pool.allocator);
        }
        if (pool.retainedBytes() > limit) {
            if (pool.spare) |spare| pool.allocator.free(spare);
            pool.spare = null;
        }
    }

    /// Bytes of capacity the pool holds, which the stream's decode budget counts.
    pub fn retainedBytes(pool: *const Pool) u128 {
        return (if (pool.spare) |spare| spare.len else 0) + pool.batch_bytes;
    }

    /// A batch from the pool, cleared and keeping its capacity, or null.
    pub fn takeBatch(pool: *Pool) ?reader_mod.ColumnChunk {
        var batch = pool.batches.pop() orelse return null;
        pool.batch_bytes -= decode.batchBytes(&batch);
        return batch;
    }

    /// Takes back a batch: keeps it for reuse when the pool has room and it
    /// holds capacity, and frees it otherwise. Leaves `batch` empty.
    pub fn giveBatch(pool: *Pool, batch: *reader_mod.ColumnChunk) void {
        defer batch.* = .{};
        // The pool counts the buffers of `decode.batchBytes`, so a dictionary's
        // offsets are not kept.
        batch.dict_offsets.clearAndFree(pool.allocator);
        const bytes = decode.batchBytes(batch);
        if (pool.open and pool.batches.items.len < pool.batch_limit and bytes > 0 and pool.retainedBytes() + bytes <= pool.byte_limit) {
            batch.clear();
            pool.batches.appendAssumeCapacity(batch.*);
            pool.batch_bytes += bytes;
            return;
        }
        batch.deinit(pool.allocator);
    }

    pub fn take(pool: *Pool, size: usize) error{OutOfMemory}![]align(64) u8 {
        if (pool.spare) |spare| {
            if (spare.len >= size) {
                pool.spare = null;
                return spare;
            }
            pool.allocator.free(spare);
            pool.spare = null;
        }
        // Batches differ by a few rows. The eighth over keeps the block from being replaced
        // for each that is a little larger, and memory that is never written costs nothing.
        return pool.allocator.alignedAlloc(u8, .@"64", size + size / 8);
    }

    /// Keeps `block` as the spare when the pool is open and the block, with the
    /// batches held, fits `byte_limit`; frees it otherwise.
    pub fn give(pool: *Pool, block: []align(64) u8) void {
        if (!pool.open or pool.batch_bytes + block.len > pool.byte_limit) return pool.allocator.free(block);
        if (pool.spare) |spare| {
            if (spare.len >= block.len) return pool.allocator.free(block);
            pool.allocator.free(spare);
        }
        pool.spare = block;
    }
};

/// Shared owner of the descriptors of one assembled array. It lives inside
/// the block it owns, so the last release gives the block back and nothing else.
const BlockOwner = struct {
    allocator: std.mem.Allocator,
    block: []align(64) u8,
    references: usize,
    pool: ?*Pool,
    /// The adopted batches, released with the array. Lives in `block`.
    kept: []reader_mod.ColumnChunk = &.{},

    pub fn release(owner: *BlockOwner) void {
        owner.references -= 1;
        if (owner.references != 0) return;
        const block = owner.block;
        const kept = owner.kept;
        if (owner.pool) |pool| {
            for (kept) |*batch| pool.giveBatch(batch);
            pool.give(block);
            pool.release();
        } else {
            for (kept) |*batch| batch.deinit(owner.allocator);
            owner.allocator.free(block);
        }
    }
};

fn releaseArray(array: *arrow.Array) callconv(.c) void {
    const owner: *BlockOwner = @ptrCast(@alignCast(array.private_data.?));
    arrow.releaseChildren(array);
    array.release = null;
    array.private_data = null;
    owner.release();
}

// --- Decimals and old timestamps ---

/// Julian day number of 1970-01-01.
const unix_epoch_julian_day = 2_440_588;
const nanos_per_day: i64 = 86_400 * std.time.ns_per_s;

/// Converts an INT96 timestamp (nanoseconds of the day as a little-endian
/// i64, then the Julian day as a little-endian i32, as Spark and Impala
/// write it) to nanoseconds since the Unix epoch.
fn int96ToUnixNanos(value: [12]u8) error{TimestampOutOfRange}!i64 {
    const nanos_of_day = std.mem.readInt(i64, value[0..8], .little);
    const julian_day = std.mem.readInt(i32, value[8..12], .little);
    if (nanos_of_day < 0 or nanos_of_day >= nanos_per_day) return error.TimestampOutOfRange;
    const days = @as(i64, julian_day) - unix_epoch_julian_day;
    const nanos = @as(i128, days) * nanos_per_day + nanos_of_day;
    return std.math.cast(i64, nanos) orelse error.TimestampOutOfRange;
}

/// Converts the big-endian two's complement value in the first `width` bytes of
/// `window`, with 1 <= width <= 8. One load replaces the byte loop:
/// the arithmetic shift drops the bytes past `width` and sign-fills the rest.
fn decimalWindow(window: *const [8]u8, width: usize) i64 {
    std.debug.assert(width >= 1 and width <= 8);
    const raw: i64 = @bitCast(std.mem.readInt(u64, window, .big));
    const shift: u6 = @intCast(64 - 8 * width);
    return raw >> shift;
}

/// Converts the unscaled value of a DECIMAL stored as BYTE_ARRAY or
/// FIXED_LEN_BYTE_ARRAY (big-endian two's complement) to i128. Values wider
/// than 16 bytes must still fit in i128.
fn decimalToI128(bytes: []const u8) error{DecimalOutOfRange}!i128 {
    if (bytes.len == 0) return 0;
    const negative = bytes[0] & 0x80 != 0;
    const extend: u8 = if (negative) 0xff else 0;
    var start: usize = 0;
    if (bytes.len > 16) {
        // The extra leading bytes must be sign extension.
        start = bytes.len - 16;
        for (bytes[0..start]) |byte| if (byte != extend) return error.DecimalOutOfRange;
        if ((bytes[start] & 0x80 != 0) != negative) return error.DecimalOutOfRange;
    }
    // Shifting the bytes in over all ones (negative) or all zeros gives the
    // sign extension without a variable-length copy.
    var value: u128 = if (negative) std.math.maxInt(u128) else 0;
    for (bytes[start..]) |byte| value = (value << 8) | byte;
    return @bitCast(value);
}

// --- Filters ---

/// A literal of a term.
pub const Literal = union(enum) {
    signed: i64,
    unsigned: u64,
    float: f64,
    bytes: []const u8,
};

/// Inclusive bounds of a `between` term.
pub const Range = struct { lo: Literal, hi: Literal };

pub const Op = union(enum) {
    eq: Literal,
    lt: Literal,
    le: Literal,
    gt: Literal,
    ge: Literal,
    between: Range,
    is_null,
    is_not_null,
};

/// One condition on one column, named by `field` or by `column`: one of the two is set.
pub const Term = struct {
    /// A flat top-level field, by its index among the root's children (`Reader.fieldIndex`).
    field: ?usize = null,
    /// A leaf column, by its index in the file (`Reader.findColumn`), which may be inside
    /// structs. A column inside a list has no value of its own for a row, so it is refused.
    column: ?usize = null,
    op: Op,
};

pub const PredicateError = error{ InvalidPredicate, UnsupportedPredicate };

/// The facts about a leaf that decide how its literals compare.
const FilterColumn = struct {
    physical: metadata.PhysicalType,
    /// Integer annotated as unsigned.
    unsigned: bool = false,
    /// A DECIMAL annotation. Decimals stored as bytes are not ordered as bytes.
    decimal: bool = false,
};

/// The column facts of a flat leaf and its schema node.
fn columnOf(column: metadata.Column, node: metadata.SchemaNode) FilterColumn {
    return .{ .physical = column.physical_type, .unsigned = isUnsigned(node), .decimal = isDecimal(node) };
}

fn isUnsigned(node: metadata.SchemaNode) bool {
    if (node.logical_type) |logical| return switch (logical) {
        .integer => |integer| !integer.signed,
        else => false,
    };
    const converted = node.converted_type orelse return false;
    return switch (converted) {
        .uint_8, .uint_16, .uint_32, .uint_64 => true,
        else => false,
    };
}

fn isDecimal(node: metadata.SchemaNode) bool {
    if (node.logical_type) |logical| return logical == .decimal;
    return node.converted_type == .decimal;
}

/// Checks that `term` can be evaluated on `column`: the literal kinds match,
/// the leaf type is ordered, and no comparison uses NaN.
fn check(term: Term, column: FilterColumn) PredicateError!void {
    switch (term.op) {
        .is_null, .is_not_null => {},
        .eq => |value| try checkValue(column, value),
        .lt => |value| try checkValue(column, value),
        .le => |value| try checkValue(column, value),
        .gt => |value| try checkValue(column, value),
        .ge => |value| try checkValue(column, value),
        .between => |range| {
            try checkValue(column, range.lo);
            try checkValue(column, range.hi);
        },
    }
}

/// The largest value of an integer leaf of `physical` width and the given sign.
fn integerMax(physical: metadata.PhysicalType, unsigned: bool) i128 {
    return switch (physical) {
        .int32 => if (unsigned) std.math.maxInt(u32) else std.math.maxInt(i32),
        .int64 => if (unsigned) std.math.maxInt(u64) else std.math.maxInt(i64),
        else => unreachable,
    };
}

/// The value of an integer literal of either sign.
fn integerLiteral(value: Literal) ?i128 {
    return switch (value) {
        .signed => |s| s,
        .unsigned => |u| u,
        else => null,
    };
}

fn checkValue(column: FilterColumn, value: Literal) PredicateError!void {
    switch (column.physical) {
        // A literal of the other sign must be within the leaf's range, so a
        // negative literal never matches an unsigned leaf.
        .int32, .int64 => switch (value) {
            .signed => |s| if (column.unsigned and (s < 0 or s > integerMax(column.physical, true))) return error.InvalidPredicate,
            .unsigned => |u| if (!column.unsigned and u > integerMax(column.physical, false)) return error.InvalidPredicate,
            else => return error.InvalidPredicate,
        },
        .float, .double => switch (value) {
            .float => |literal| if (std.math.isNan(literal)) return error.UnsupportedPredicate,
            else => return error.InvalidPredicate,
        },
        .byte_array => {
            if (column.decimal) return error.UnsupportedPredicate;
            if (value != .bytes) return error.InvalidPredicate;
        },
        else => return error.UnsupportedPredicate,
    }
}

/// What the column order of a leaf says about its min and max.
const Order = enum {
    /// The order is unknown, absent, or not one of the orders below: bounds are never used.
    unordered,
    /// TYPE_ORDER: the leaf's type defines the order of its bounds.
    type_defined,
    /// IEEE_754_TOTAL_ORDER on a FLOAT or DOUBLE leaf.
    ieee_754_total,
};

/// What one row group or page knows about a column: its row count, its null
/// count when known, and its bounds when known.
const Bounds = struct {
    rows: u64,
    nulls: ?u64 = null,
    min: ?[]const u8 = null,
    max: ?[]const u8 = null,
    order: Order = .type_defined,
};

/// Compares a stored bound with a literal. Null when the bound cannot be
/// compared: a wrong length or a NaN.
fn compareBound(column: FilterColumn, bytes: []const u8, value: Literal) ?std.math.Order {
    switch (column.physical) {
        .int32 => {
            if (bytes.len != 4) return null;
            const raw = std.mem.readInt(u32, bytes[0..4], .little);
            const stored: i128 = if (column.unsigned) raw else @as(i32, @bitCast(raw));
            return std.math.order(stored, integerLiteral(value) orelse return null);
        },
        .int64 => {
            if (bytes.len != 8) return null;
            const raw = std.mem.readInt(u64, bytes[0..8], .little);
            const stored: i128 = if (column.unsigned) raw else @as(i64, @bitCast(raw));
            return std.math.order(stored, integerLiteral(value) orelse return null);
        },
        .float => {
            if (bytes.len != 4) return null;
            const stored: f32 = @bitCast(std.mem.readInt(u32, bytes[0..4], .little));
            if (std.math.isNan(stored)) return null;
            const literal = switch (value) {
                .float => |f| f,
                else => return null,
            };
            return std.math.order(@as(f64, stored), literal);
        },
        .double => {
            if (bytes.len != 8) return null;
            const stored: f64 = @bitCast(std.mem.readInt(u64, bytes[0..8], .little));
            if (std.math.isNan(stored)) return null;
            const literal = switch (value) {
                .float => |f| f,
                else => return null,
            };
            return std.math.order(stored, literal);
        },
        .byte_array => {
            const literal = switch (value) {
                .bytes => |b| b,
                else => return null,
            };
            return std.mem.order(u8, bytes, literal);
        },
        else => return null,
    }
}

/// Whether both bounds are NaN. Under IEEE 754 total order the bounds of a
/// column are NaN only when every non-null value is NaN.
fn allNaN(column: FilterColumn, min: ?[]const u8, max: ?[]const u8) bool {
    return isNanBound(column, min orelse return false) and isNanBound(column, max orelse return false);
}

fn isNanBound(column: FilterColumn, bytes: []const u8) bool {
    return switch (column.physical) {
        .float => bytes.len == 4 and std.math.isNan(@as(f32, @bitCast(std.mem.readInt(u32, bytes[0..4], .little)))),
        .double => bytes.len == 8 and std.math.isNan(@as(f64, @bitCast(std.mem.readInt(u64, bytes[0..8], .little)))),
        else => false,
    };
}

/// The literal rounded to the width of a FLOAT column. A comparison that allows equality
/// keeps every row with it that it keeps in DOUBLE. One that does not would lose the rows that
/// lie between the two, so it takes the literal as it is.
fn rounded(column: FilterColumn, value: Literal) Literal {
    return if (column.physical == .float and value == .float) .{ .float = @as(f32, @floatCast(value.float)) } else value;
}

// Each helper answers "may this bound allow the comparison"; an unknown bound allows it.

fn minAtMost(column: FilterColumn, min: ?[]const u8, value: Literal) bool {
    const bound = min orelse return true;
    const order = compareBound(column, bound, rounded(column, value)) orelse return true;
    return order != .gt;
}

fn minBelow(column: FilterColumn, min: ?[]const u8, value: Literal) bool {
    const bound = min orelse return true;
    const order = compareBound(column, bound, value) orelse return true;
    return order == .lt;
}

fn maxAtLeast(column: FilterColumn, max: ?[]const u8, value: Literal) bool {
    const bound = max orelse return true;
    const order = compareBound(column, bound, rounded(column, value)) orelse return true;
    return order != .lt;
}

fn maxAbove(column: FilterColumn, max: ?[]const u8, value: Literal) bool {
    const bound = max orelse return true;
    const order = compareBound(column, bound, value) orelse return true;
    return order == .gt;
}

/// Whether a row group or page with `bounds` may hold a row that matches `op`.
fn mayMatch(op: Op, column: FilterColumn, bounds: Bounds) bool {
    switch (op) {
        .is_null => return if (bounds.nulls) |nulls| nulls > 0 else true,
        .is_not_null => return if (bounds.nulls) |nulls| nulls < bounds.rows else true,
        else => {},
    }
    // A comparison never matches a null, so an all-null span has no match.
    if (bounds.nulls) |nulls| if (nulls >= bounds.rows) return false;
    if (bounds.order == .unordered) return true;
    // A NaN matches no comparison with a non-NaN literal, so a span whose
    // non-null values are all NaN has no match.
    if (bounds.order == .ieee_754_total and allNaN(column, bounds.min, bounds.max)) return false;
    return switch (op) {
        .eq => |value| minAtMost(column, bounds.min, value) and maxAtLeast(column, bounds.max, value),
        .lt => |value| minBelow(column, bounds.min, value),
        .le => |value| minAtMost(column, bounds.min, value),
        .gt => |value| maxAbove(column, bounds.max, value),
        .ge => |value| maxAtLeast(column, bounds.max, value),
        .between => |range| minAtMost(column, bounds.min, range.hi) and maxAtLeast(column, bounds.max, range.lo),
        .is_null, .is_not_null => unreachable,
    };
}

/// A half-open span of rows in a row group.
const Interval = struct {
    start: u64,
    end: u64,
};

/// Appends `start..end` to `list`, merging it into the last span when they touch.
fn appendInterval(allocator: std.mem.Allocator, list: *std.ArrayList(Interval), start: u64, end: u64) std.mem.Allocator.Error!void {
    if (start >= end) return;
    if (list.items.len > 0 and list.items[list.items.len - 1].end == start) {
        list.items[list.items.len - 1].end = end;
        return;
    }
    try list.append(allocator, .{ .start = start, .end = end });
}

/// The row spans of a row group's pages that may match `op`, from the
/// ColumnIndex and the OffsetIndex of the same chunk. The two must describe
/// the same pages. `rows` is the row group's row count.
fn pageRanges(
    allocator: std.mem.Allocator,
    op: Op,
    column: FilterColumn,
    rows: u64,
    locations: []const metadata.PageLocation,
    index: metadata.ColumnIndex,
    order: Order,
) (std.mem.Allocator.Error || error{InvalidMetadata})![]Interval {
    var list: std.ArrayList(Interval) = .empty;
    errdefer list.deinit(allocator);
    for (locations, 0..) |location, page| {
        const start: u64 = @intCast(location.first_row);
        const end: u64 = if (page + 1 < locations.len) @intCast(locations[page + 1].first_row) else rows;
        if (end < start or end > rows) return error.InvalidMetadata;
        const page_rows = end - start;
        const all_null = index.null_pages[page];
        const nulls: ?u64 = if (all_null) page_rows else if (index.null_counts) |counts| countOf(counts[page], page_rows) else null;
        const bounds: Bounds = .{
            .rows = page_rows,
            .nulls = nulls,
            .min = if (all_null) null else index.min_values[page],
            .max = if (all_null) null else index.max_values[page],
            .order = order,
        };
        if (mayMatch(op, column, bounds)) try appendInterval(allocator, &list, start, end);
    }
    return list.toOwnedSlice(allocator);
}

/// A null count as a row count, or null when it is negative or above `rows`.
fn countOf(count: i64, rows: u64) ?u64 {
    if (count < 0) return null;
    const value: u64 = @intCast(count);
    return if (value > rows) null else value;
}

/// The spans that lie in both `a` and `b`. Both lists are sorted and disjoint.
fn intersect(allocator: std.mem.Allocator, a: []const Interval, b: []const Interval) std.mem.Allocator.Error![]Interval {
    var list: std.ArrayList(Interval) = .empty;
    errdefer list.deinit(allocator);
    var i: usize = 0;
    var j: usize = 0;
    while (i < a.len and j < b.len) {
        const start = @max(a[i].start, b[j].start);
        const end = @min(a[i].end, b[j].end);
        if (start < end) try list.append(allocator, .{ .start = start, .end = end });
        if (a[i].end < b[j].end) i += 1 else j += 1;
    }
    return list.toOwnedSlice(allocator);
}

// --- Tests ---

test "[unit] - [record batch]: only TYPE_ORDER and IEEE total order on a float give usable bounds" {
    const orders = [_]metadata.ColumnOrder{ .type_defined, .ieee_754_total, .ieee_754_total, .int96_timestamp, .unrecognized };
    try std.testing.expectEqual(Order.type_defined, statsOrder(&orders, 0, .int64));
    try std.testing.expectEqual(Order.ieee_754_total, statsOrder(&orders, 1, .double));
    try std.testing.expectEqual(Order.ieee_754_total, statsOrder(&orders, 2, .float));
    // IEEE total order on an integer, an INT96 order, an unknown order, and a leaf without an order are never used.
    try std.testing.expectEqual(Order.unordered, statsOrder(&orders, 1, .int64));
    try std.testing.expectEqual(Order.unordered, statsOrder(&orders, 3, .int96));
    try std.testing.expectEqual(Order.unordered, statsOrder(&orders, 4, .int64));
    try std.testing.expectEqual(Order.unordered, statsOrder(&orders, 5, .double));
}

test "[unit] - [record batch]: compacts a window to the entries no batch has taken" {
    const allocator = std.testing.allocator;
    var leaf: Leaf = undefined;
    leaf.entry = 2;
    leaf.slot = 2;
    leaf.pages = undefined;
    leaf.pages.batch = .{ .physical_type = .int32, .layout = .spaced };
    var remap: std.ArrayList(u32) = .empty;
    defer remap.deinit(allocator);
    defer leaf.pages.batch.deinit(allocator);
    try leaf.pages.batch.value_bytes.appendSlice(allocator, std.mem.sliceAsBytes(&[_]i32{ 10, 11, 12, 13 }));
    leaf.pages.batch.len = 4;
    leaf.pages.batch.value_count = 4;
    const storage = leaf.pages.batch.value_bytes.allocatedSlice();
    try compact(allocator, &leaf, &remap);
    try std.testing.expectEqual(@as(usize, 0), leaf.entry);
    try std.testing.expectEqual(@as(usize, 2), leaf.pages.batch.len);
    const kept = leaf.pages.batch.values(i32) catch unreachable;
    try std.testing.expectEqual(@as(usize, 2), kept.len);
    try std.testing.expectEqual(@as(i32, 12), kept[0]);
    try std.testing.expectEqual(@as(i32, 13), kept[1]);
    // The buffer stays for the next batch, which fills it again.
    try std.testing.expectEqual(storage.ptr, leaf.pages.batch.value_bytes.allocatedSlice().ptr);
    try std.testing.expectEqual(storage.len, leaf.pages.batch.value_bytes.capacity);
}

test "[property] - [record batch]: a shifted window holds what a copy of its entries holds" {
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var remap: std.ArrayList(u32) = .empty;
    defer remap.deinit(allocator);
    for (0..300) |round| {
        // Lists of optional elements, or optional rows.
        const nested = round % 2 == 0;
        var window: ColumnChunk = .{ .layout = .spaced, .physical_type = ([_]metadata.PhysicalType{ .int64, .boolean, .byte_array })[round % 3] };
        defer window.deinit(allocator);
        window.max_repetition_level = @intFromBool(nested);
        window.max_definition_level = if (nested) 3 else 1;
        window.element_definition_level = if (nested) 2 else 0;
        if (window.physical_type == .byte_array) try window.offsets.append(allocator, 0);
        for (0..random.uintAtMost(usize, 200)) |i| {
            const definition: u16 = if (nested) random.uintAtMost(u16, 3) else random.uintAtMost(u16, 1);
            if (nested) {
                try window.def_levels.append(allocator, definition);
                try window.rep_levels.append(allocator, if (i == 0 or definition < 2) 0 else random.uintAtMost(u16, 1));
            }
            const present = definition == window.max_definition_level;
            window.len += 1;
            window.null_entries += @intFromBool(!present);
            if (definition < window.element_definition_level) continue;
            const slot = window.value_count;
            if (slot % 8 == 0) try window.validity_bits.append(allocator, 0);
            if (present) bits.set(window.validity_bits.items, slot, true) else window.null_slots += 1;
            switch (window.physical_type) {
                .boolean => {
                    if (slot % 8 == 0) try window.value_bytes.append(allocator, 0);
                    bits.set(window.value_bytes.items, slot, present and random.boolean());
                },
                .byte_array => {
                    for (0..if (present) random.uintAtMost(usize, 9) else 0) |_| try window.bytes.append(allocator, random.int(u8));
                    try window.offsets.append(allocator, @intCast(window.bytes.items.len));
                },
                else => try window.value_bytes.appendSlice(allocator, std.mem.asBytes(&@as(u64, if (present) random.int(u64) else 0))),
            }
            window.value_count += 1;
        }
        const entry = random.uintAtMost(usize, window.len);
        const slot = if (nested) bits.countAtLeast(window.def_levels.items[0..entry], 2) else entry;
        var copy: ColumnChunk = .{};
        defer copy.deinit(allocator);
        try appendRange(allocator, &copy, &window, entry, window.len, slot, window.value_count, &remap);
        try shiftWindow(&window, entry, slot);
        inline for (.{ "len", "value_count", "null_slots", "null_entries" }) |name| try std.testing.expectEqual(@field(copy, name), @field(window, name));
        inline for (.{ "def_levels", "rep_levels", "offsets", "bytes" }) |name| {
            const Item = std.meta.Elem(@TypeOf(@field(copy, name).items));
            try std.testing.expectEqualSlices(Item, @field(copy, name).items, @field(window, name).items);
        }
        for (0..copy.value_count) |i| {
            try std.testing.expectEqual(copy.isNull(i), window.isNull(i));
            if (copy.physical_type == .boolean) try std.testing.expectEqual(copy.boolean(i), window.boolean(i));
        }
        if (copy.physical_type == .int64) try std.testing.expectEqualSlices(u8, copy.value_bytes.items, window.value_bytes.items);
    }
}

test "[unit] - [record batch]: a window moves into released storage with its entries and its capacity" {
    const allocator = std.testing.allocator;
    var list: std.ArrayList(u32) = .empty;
    defer list.deinit(allocator);
    try list.appendSlice(allocator, &.{ 7, 8, 9 });
    var storage: std.ArrayList(u32) = .empty;
    defer storage.deinit(allocator);
    try storage.ensureTotalCapacityPrecise(allocator, 1000);
    const released = storage.allocatedSlice().ptr;
    try moveInto(allocator, &list, &storage, 1000);
    try std.testing.expectEqual(released, list.items.ptr);
    try std.testing.expectEqualSlices(u32, &.{ 7, 8, 9 }, list.items);
    // Storage that is too small grows, and a list with the room keeps its buffer.
    try moveInto(allocator, &list, &storage, 2000);
    try std.testing.expect(list.capacity >= 2000);
    try std.testing.expectEqualSlices(u32, &.{ 7, 8, 9 }, list.items);
    const kept = list.items.ptr;
    try moveInto(allocator, &list, &storage, 10);
    try std.testing.expectEqual(kept, list.items.ptr);
}

test "[failure] - [record batch]: a row group over the group budget fails and returns no part of it" {
    const gpa = std.testing.allocator;
    const writer = @import("writer.zig");
    var values: [1000]i64 = undefined;
    for (&values, 0..) |*value, i| value.* = @intCast(i);
    var batch: ColumnChunk = .{ .physical_type = .int64, .len = values.len, .value_count = values.len, .row_count = values.len };
    defer batch.deinit(gpa);
    try batch.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(&values));
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var file = try writer.Writer.init(gpa, &output.writer, &.{.{ .name = "x", .physical_type = .int64, .nullable = false }}, .{});
    defer file.deinit();
    try file.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = values.len }});
    try file.finish();

    var reader = try reader_mod.openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    // A required int64 record costs 13 bytes: 4 for its entry, and 8 for the value and 1 for its validity byte.
    const group_cost = 13 * values.len;
    try std.testing.expectError(error.OutputTooLarge, readGroup(gpa, &reader, 0, null, group_cost - 1));
    // The stored page fits this budget, but 769 of the 1,000 records do, so the batch stops early and the call still fails.
    try std.testing.expectError(error.OutputTooLarge, readGroup(gpa, &reader, 0, null, 10_000));
    var whole = try readGroup(gpa, &reader, 0, null, group_cost);
    defer whole.deinit();
    try std.testing.expectEqual(@as(i64, values.len), whole.array.length);
}

test "[edge] - [record pool]: a released block stays only while the pool is open and has room for it" {
    const gpa = std.testing.allocator;
    const pool = try Pool.create(gpa, 1);
    pool.byte_limit = 128;
    pool.give(try gpa.alignedAlloc(u8, .@"64", 192));
    try std.testing.expectEqual(@as(u128, 0), pool.retainedBytes());
    pool.give(try gpa.alignedAlloc(u8, .@"64", 128));
    try std.testing.expectEqual(@as(u128, 128), pool.retainedBytes());
    const block = try pool.take(100);
    try std.testing.expectEqual(@as(usize, 128), block.len);
    pool.close();
    pool.give(block);
    try std.testing.expectEqual(@as(u128, 0), pool.retainedBytes());
    pool.release();
}

test "[unit] - [int96]: converts Spark timestamps and rejects out-of-range days" {
    // 2000-01-01T00:00:01: Julian day 2451545, one second into the day.
    var value: [12]u8 = undefined;
    std.mem.writeInt(i64, value[0..8], std.time.ns_per_s, .little);
    std.mem.writeInt(i32, value[8..12], 2_451_545, .little);
    try std.testing.expectEqual(@as(i64, 946_684_801_000_000_000), try int96ToUnixNanos(value));

    std.mem.writeInt(i32, value[8..12], std.math.maxInt(i32), .little);
    try std.testing.expectError(error.TimestampOutOfRange, int96ToUnixNanos(value));
    std.mem.writeInt(i32, value[8..12], unix_epoch_julian_day, .little);
    std.mem.writeInt(i64, value[0..8], nanos_per_day, .little);
    try std.testing.expectError(error.TimestampOutOfRange, int96ToUnixNanos(value));
}

test "[edge] - [int96]: checks the final timestamp at both i64 limits" {
    const timestamps = [_]i128{
        @as(i128, std.math.minInt(i64)) - 1,
        std.math.minInt(i64),
        @as(i128, std.math.minInt(i64)) + 1,
        -1,
        0,
        std.math.maxInt(i64),
        @as(i128, std.math.maxInt(i64)) + 1,
    };
    for (timestamps) |nanos| {
        var value: [12]u8 = undefined;
        const day = @divFloor(nanos, nanos_per_day) + unix_epoch_julian_day;
        std.mem.writeInt(i64, value[0..8], @intCast(@mod(nanos, nanos_per_day)), .little);
        std.mem.writeInt(i32, value[8..12], @intCast(day), .little);
        if (std.math.cast(i64, nanos)) |expected| {
            try std.testing.expectEqual(expected, try int96ToUnixNanos(value));
        } else {
            try std.testing.expectError(error.TimestampOutOfRange, int96ToUnixNanos(value));
        }
    }
}

test "[unit] - [decimal]: sign-extends big-endian unscaled values" {
    try std.testing.expectEqual(@as(i128, 0x0102), try decimalToI128(&.{ 0x01, 0x02 }));
    try std.testing.expectEqual(@as(i128, -2), try decimalToI128(&.{ 0xff, 0xfe }));
    try std.testing.expectEqual(@as(i128, -1), try decimalToI128(&@as([20]u8, @splat(0xff))));
    try std.testing.expectError(error.DecimalOutOfRange, decimalToI128(&([_]u8{0x01} ++ @as([16]u8, @splat(0)))));
}

test "[unit] - [decimal]: a fixed-width window converts like the byte loop" {
    const values = [_][]const u8{
        &.{0x01},
        &.{0xff},
        &.{ 0x80, 0x00 },
        &.{ 0x7f, 0xff, 0xff },
        &.{ 0xff, 0x00, 0x01 },
        &.{ 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd },
        &.{ 0x80, 0, 0, 0, 0, 0, 0, 0 },
    };
    for (values) |value| {
        // The bytes past the value hold garbage: the conversion must shift them out.
        var window: [8]u8 = @splat(0xee);
        @memcpy(window[0..value.len], value);
        try std.testing.expectEqual(try decimalToI128(value), decimalWindow(&window, value.len));
    }
}

test "[unit] - [predicate]: checks literal kinds against the leaf type" {
    const int32: FilterColumn = .{ .physical = .int32 };
    const int64: FilterColumn = .{ .physical = .int64 };
    const uint32: FilterColumn = .{ .physical = .int32, .unsigned = true };
    try check(.{ .field = 0, .op = .{ .eq = .{ .signed = 1 } } }, int64);
    try check(.{ .field = 0, .op = .{ .ge = .{ .unsigned = 1 } } }, uint32);
    // A literal of the other sign is accepted within the leaf's range.
    try check(.{ .field = 0, .op = .{ .eq = .{ .unsigned = 1 } } }, int64);
    try check(.{ .field = 0, .op = .{ .eq = .{ .signed = std.math.maxInt(u32) } } }, uint32);
    try check(.{ .field = 0, .op = .{ .eq = .{ .unsigned = std.math.maxInt(i32) } } }, int32);
    try std.testing.expectError(error.InvalidPredicate, check(.{ .field = 0, .op = .{ .eq = .{ .unsigned = 1 << 63 } } }, int64));
    try std.testing.expectError(error.InvalidPredicate, check(.{ .field = 0, .op = .{ .eq = .{ .unsigned = 1 << 31 } } }, int32));
    try std.testing.expectError(error.InvalidPredicate, check(.{ .field = 0, .op = .{ .eq = .{ .signed = -1 } } }, uint32));
    try std.testing.expectError(error.InvalidPredicate, check(.{ .field = 0, .op = .{ .eq = .{ .signed = 1 << 32 } } }, uint32));
    try std.testing.expectError(error.InvalidPredicate, check(.{ .field = 0, .op = .{ .eq = .{ .bytes = "a" } } }, int64));
    try std.testing.expectError(error.UnsupportedPredicate, check(.{ .field = 0, .op = .{ .eq = .{ .float = std.math.nan(f64) } } }, .{ .physical = .double }));
    try std.testing.expectError(error.UnsupportedPredicate, check(.{ .field = 0, .op = .{ .eq = .{ .signed = 1 } } }, .{ .physical = .boolean }));
    try std.testing.expectError(error.UnsupportedPredicate, check(.{ .field = 0, .op = .{ .eq = .{ .bytes = "a" } } }, .{ .physical = .byte_array, .decimal = true }));
    try check(.{ .field = 0, .op = .is_null }, .{ .physical = .int96 });
}

test "[unit] - [predicate]: integer bounds keep every row that may match" {
    const column: FilterColumn = .{ .physical = .int64 };
    var min: [8]u8 = undefined;
    var max: [8]u8 = undefined;
    std.mem.writeInt(i64, &min, 10, .little);
    std.mem.writeInt(i64, &max, 20, .little);
    const bounds: Bounds = .{ .rows = 5, .nulls = 0, .min = &min, .max = &max };
    try std.testing.expect(mayMatch(.{ .eq = .{ .signed = 15 } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .eq = .{ .signed = 9 } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .lt = .{ .signed = 10 } }, column, bounds));
    try std.testing.expect(mayMatch(.{ .le = .{ .signed = 10 } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .gt = .{ .signed = 20 } }, column, bounds));
    try std.testing.expect(mayMatch(.{ .ge = .{ .signed = 20 } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .between = .{ .lo = .{ .signed = 21 }, .hi = .{ .signed = 30 } } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .between = .{ .lo = .{ .signed = 0 }, .hi = .{ .signed = 9 } } }, column, bounds));
    try std.testing.expect(mayMatch(.{ .between = .{ .lo = .{ .signed = 20 }, .hi = .{ .signed = 25 } } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .gt = .{ .unsigned = 20 } }, column, bounds));
    try std.testing.expect(mayMatch(.{ .ge = .{ .unsigned = 20 } }, column, bounds));
}

test "[unit] - [predicate]: unsigned bounds compare as unsigned" {
    const column: FilterColumn = .{ .physical = .int32, .unsigned = true };
    var min: [4]u8 = undefined;
    var max: [4]u8 = undefined;
    std.mem.writeInt(u32, &min, 1, .little);
    std.mem.writeInt(u32, &max, 0xFFFF_FFF0, .little);
    const bounds: Bounds = .{ .rows = 2, .nulls = 0, .min = &min, .max = &max };
    try std.testing.expect(mayMatch(.{ .ge = .{ .unsigned = 0x8000_0000 } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .gt = .{ .unsigned = 0xFFFF_FFF0 } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .gt = .{ .signed = 0xFFFF_FFF0 } }, column, bounds));
    try std.testing.expect(mayMatch(.{ .eq = .{ .signed = 1 } }, column, bounds));
}

test "[unit] - [predicate]: NaN and malformed bounds never prune" {
    const column: FilterColumn = .{ .physical = .double };
    var nan_bytes: [8]u8 = undefined;
    var one: [8]u8 = undefined;
    std.mem.writeInt(u64, &nan_bytes, @bitCast(std.math.nan(f64)), .little);
    std.mem.writeInt(u64, &one, @bitCast(@as(f64, 1.0)), .little);
    // A NaN minimum disables the minimum side: `< 0` keeps the span, and the
    // maximum (1.0) still prunes `> 100`.
    const nan_min: Bounds = .{ .rows = 4, .nulls = 0, .min = &nan_bytes, .max = &one };
    try std.testing.expect(mayMatch(.{ .lt = .{ .float = 0.0 } }, column, nan_min));
    try std.testing.expect(!mayMatch(.{ .gt = .{ .float = 100.0 } }, column, nan_min));
    const short: Bounds = .{ .rows = 4, .nulls = 0, .min = "abc", .max = "abc" };
    try std.testing.expect(mayMatch(.{ .eq = .{ .float = 5.0 } }, column, short));
}

test "[unit] - [predicate]: a FLOAT row stays when either width of the literal matches it" {
    const column: FilterColumn = .{ .physical = .float };
    // The FLOAT nearest 0.1 lies above it, and the one nearest 0.3 above it too; the one nearest
    // 0.7 lies below it.
    for ([_]f64{ 0.1, 0.3, 0.7, 0.5 }) |literal| {
        const value: f32 = @floatCast(literal);
        var stored: [4]u8 = undefined;
        std.mem.writeInt(u32, &stored, @bitCast(value), .little);
        const bounds: Bounds = .{ .rows = 1, .nulls = 0, .min = &stored, .max = &stored };
        const wide: f64 = value;
        try std.testing.expect(mayMatch(.{ .eq = .{ .float = literal } }, column, bounds));
        try std.testing.expect(mayMatch(.{ .le = .{ .float = literal } }, column, bounds));
        try std.testing.expect(mayMatch(.{ .ge = .{ .float = literal } }, column, bounds));
        try std.testing.expect(mayMatch(.{ .between = .{ .lo = .{ .float = literal }, .hi = .{ .float = literal } } }, column, bounds));
        try std.testing.expectEqual(wide < literal, mayMatch(.{ .lt = .{ .float = literal } }, column, bounds));
        try std.testing.expectEqual(wide > literal, mayMatch(.{ .gt = .{ .float = literal } }, column, bounds));
        try std.testing.expect(!mayMatch(.{ .eq = .{ .float = literal + 0.1 } }, column, bounds));
    }
}

test "[unit] - [predicate]: byte bounds compare in unsigned byte order" {
    const column: FilterColumn = .{ .physical = .byte_array };
    const bounds: Bounds = .{ .rows = 3, .nulls = 0, .min = "Al", .max = "Ke" };
    try std.testing.expect(mayMatch(.{ .eq = .{ .bytes = "Bob" } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .eq = .{ .bytes = "Zed" } }, column, bounds));
    try std.testing.expect(!mayMatch(.{ .lt = .{ .bytes = "Al" } }, column, bounds));
    // Bytes above 0x7f sort above ASCII, as they do in the unsigned order.
    try std.testing.expect(!mayMatch(.{ .ge = .{ .bytes = "\xff" } }, column, bounds));
}

test "[unit] - [predicate]: null counts decide the null tests and empty spans" {
    const column: FilterColumn = .{ .physical = .int32 };
    const none: Bounds = .{ .rows = 4, .nulls = 0 };
    try std.testing.expect(!mayMatch(.is_null, column, none));
    try std.testing.expect(mayMatch(.is_not_null, column, none));
    const all: Bounds = .{ .rows = 4, .nulls = 4 };
    try std.testing.expect(!mayMatch(.is_not_null, column, all));
    try std.testing.expect(!mayMatch(.{ .eq = .{ .signed = 1 } }, column, all));
    const unknown: Bounds = .{ .rows = 4 };
    try std.testing.expect(mayMatch(.is_null, column, unknown));
    try std.testing.expect(mayMatch(.{ .eq = .{ .signed = 1 } }, column, unknown));
    const unordered: Bounds = .{ .rows = 4, .nulls = 0, .min = "\x09\x00\x00\x00", .max = "\x09\x00\x00\x00", .order = .unordered };
    try std.testing.expect(mayMatch(.{ .eq = .{ .signed = 1 } }, column, unordered));
}

test "[unit] - [predicate]: page ranges merge adjacent matching pages" {
    const allocator = std.testing.allocator;
    const locations = [_]metadata.PageLocation{
        .{ .offset = 4, .compressed_size = 10, .first_row = 0 },
        .{ .offset = 20, .compressed_size = 10, .first_row = 10 },
        .{ .offset = 40, .compressed_size = 10, .first_row = 20 },
        .{ .offset = 60, .compressed_size = 10, .first_row = 30 },
    };
    // Page k holds values 10k..10k+9, except page 2, which is all null.
    var page_min: [4][8]u8 = undefined;
    var page_max: [4][8]u8 = undefined;
    for (0..4) |page| {
        std.mem.writeInt(i64, &page_min[page], @intCast(page * 10), .little);
        std.mem.writeInt(i64, &page_max[page], @intCast(page * 10 + 9), .little);
    }
    const index: metadata.ColumnIndex = .{
        .null_pages = &.{ false, false, true, false },
        .min_values = &.{ page_min[0][0..], page_min[1][0..], "", page_min[3][0..] },
        .max_values = &.{ page_max[0][0..], page_max[1][0..], "", page_max[3][0..] },
    };
    const ranges = try pageRanges(allocator, .{ .ge = .{ .signed = 5 } }, .{ .physical = .int64 }, 40, &locations, index, .type_defined);
    defer allocator.free(ranges);
    try std.testing.expectEqualSlices(Interval, &.{ .{ .start = 0, .end = 20 }, .{ .start = 30, .end = 40 } }, ranges);
    const not_null = try pageRanges(allocator, .is_not_null, .{ .physical = .int64 }, 40, &locations, index, .type_defined);
    defer allocator.free(not_null);
    try std.testing.expectEqualSlices(Interval, &.{ .{ .start = 0, .end = 20 }, .{ .start = 30, .end = 40 } }, not_null);
    const common = try intersect(allocator, ranges, &.{.{ .start = 5, .end = 35 }});
    defer allocator.free(common);
    try std.testing.expectEqualSlices(Interval, &.{ .{ .start = 5, .end = 20 }, .{ .start = 30, .end = 35 } }, common);
}

test "[unit] - [predicate]: under IEEE total order a span of NaN bounds matches no comparison" {
    const column: FilterColumn = .{ .physical = .double };
    var nan_bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &nan_bytes, @bitCast(std.math.nan(f64)), .little);
    const span: Bounds = .{ .rows = 4, .nulls = 0, .min = &nan_bytes, .max = &nan_bytes, .order = .ieee_754_total };
    try std.testing.expect(!mayMatch(.{ .eq = .{ .float = 0.0 } }, column, span));
    try std.testing.expect(!mayMatch(.{ .le = .{ .float = 1.0 } }, column, span));
    try std.testing.expect(!mayMatch(.{ .gt = .{ .float = -1.0e300 } }, column, span));
    try std.testing.expect(!mayMatch(.{ .between = .{ .lo = .{ .float = -1.0 }, .hi = .{ .float = 1.0 } } }, column, span));
    // Nulls do not match a comparison either, and the null tests still see them.
    const with_nulls: Bounds = .{ .rows = 4, .nulls = 1, .min = &nan_bytes, .max = &nan_bytes, .order = .ieee_754_total };
    try std.testing.expect(!mayMatch(.{ .ge = .{ .float = 0.0 } }, column, with_nulls));
    try std.testing.expect(mayMatch(.is_null, column, with_nulls));
    try std.testing.expect(mayMatch(.is_not_null, column, with_nulls));
    // Under TYPE_ORDER a NaN bound says nothing, so the span may match.
    var type_defined = span;
    type_defined.order = .type_defined;
    try std.testing.expect(mayMatch(.{ .eq = .{ .float = 0.0 } }, column, type_defined));
}

test "[unit] - [predicate]: under IEEE total order a minimum of -0.0 and a maximum of +0.0 keep both zeros" {
    const column: FilterColumn = .{ .physical = .double };
    var min: [8]u8 = undefined;
    var max: [8]u8 = undefined;
    std.mem.writeInt(u64, &min, @bitCast(@as(f64, -0.0)), .little);
    std.mem.writeInt(u64, &max, @bitCast(@as(f64, 0.0)), .little);
    const zeros: Bounds = .{ .rows = 2, .nulls = 0, .min = &min, .max = &max, .order = .ieee_754_total };
    try std.testing.expect(mayMatch(.{ .eq = .{ .float = 0.0 } }, column, zeros));
    try std.testing.expect(!mayMatch(.{ .gt = .{ .float = 0.0 } }, column, zeros));
    try std.testing.expect(!mayMatch(.{ .lt = .{ .float = 0.0 } }, column, zeros));
}

const test_rows = 9;
const test_leaves = 14;

const test_schema = [_]metadata.SchemaNode{
    .{ .name = "schema", .num_children = 13 },
    .{ .name = "i32", .physical_type = .int32, .repetition = .required },
    .{ .name = "i16", .physical_type = .int32, .repetition = .optional, .logical_type = .{ .integer = .{ .bit_width = 16, .signed = true } } },
    .{ .name = "u8", .physical_type = .int32, .repetition = .optional, .logical_type = .{ .integer = .{ .bit_width = 8, .signed = false } } },
    .{ .name = "i64", .physical_type = .int64, .repetition = .optional },
    .{ .name = "f64", .physical_type = .double, .repetition = .optional },
    .{ .name = "flag", .physical_type = .boolean, .repetition = .optional },
    .{ .name = "text", .physical_type = .byte_array, .repetition = .optional, .logical_type = .string },
    .{ .name = "blob", .physical_type = .byte_array, .repetition = .optional },
    .{ .name = "fixed4", .physical_type = .fixed_len_byte_array, .type_length = 4, .repetition = .optional },
    .{ .name = "dec", .physical_type = .int32, .repetition = .optional, .logical_type = .{ .decimal = .{ .precision = 5, .scale = 2 } } },
    .{ .name = "ts96", .physical_type = .int96, .repetition = .optional },
    .{ .name = "group", .repetition = .optional, .num_children = 2 },
    .{ .name = "i32", .physical_type = .int32, .repetition = .optional },
    .{ .name = "text", .physical_type = .byte_array, .repetition = .optional, .logical_type = .string },
    .{ .name = "record", .repetition = .required, .num_children = 1 },
    .{ .name = "i64", .physical_type = .int64, .repetition = .required },
};

/// Sets bit `i` of `bitmap`. Arrow stores validity and booleans as bit `i % 8`
/// of byte `i / 8`, least significant first. The checks read bits with the same
/// rule, written out here rather than shared with the production bit helpers.
fn setBit(bitmap: []u8, i: usize, value: bool) void {
    const mask = @as(u8, 1) << @intCast(i % 8);
    if (value) bitmap[i / 8] |= mask else bitmap[i / 8] &= ~mask;
}

/// A spaced leaf whose rows are valid where `valid` says, or where `levels`
/// reaches `max_def` when `max_def` is above 1, as the decoder builds it.
fn testLeaf(allocator: std.mem.Allocator, physical: metadata.PhysicalType, type_length: u32, max_def: u16, valid: []const bool, levels: []const u16) !reader_mod.ColumnChunk {
    const rows = if (max_def > 1) levels.len else valid.len;
    var batch: reader_mod.ColumnChunk = .{ .physical_type = physical, .type_length = type_length, .max_definition_level = max_def, .len = rows, .value_count = rows, .row_count = rows };
    if (max_def > 1) try batch.def_levels.appendSlice(allocator, levels);
    if (max_def > 0) {
        try batch.validity_bits.resize(allocator, (rows + 7) / 8);
        @memset(batch.validity_bits.items, 0);
        for (0..rows) |i| {
            const present = if (max_def > 1) levels[i] == max_def else valid[i];
            setBit(batch.validity_bits.items, i, present);
            batch.null_slots += @intFromBool(!present);
        }
        batch.null_entries = batch.null_slots;
    }
    return batch;
}

fn appendTestValues(comptime T: type, allocator: std.mem.Allocator, batch: *reader_mod.ColumnChunk, values: []const T) !void {
    try batch.value_bytes.appendSlice(allocator, std.mem.sliceAsBytes(values));
}

fn appendTestBools(allocator: std.mem.Allocator, batch: *reader_mod.ColumnChunk, values: []const bool) !void {
    try batch.value_bytes.resize(allocator, (values.len + 7) / 8);
    @memset(batch.value_bytes.items, 0);
    for (values, 0..) |value, i| setBit(batch.value_bytes.items, i, value);
}

fn appendTestStrings(allocator: std.mem.Allocator, batch: *reader_mod.ColumnChunk, values: []const []const u8) !void {
    try batch.offsets.append(allocator, 0);
    for (values) |value| {
        try batch.bytes.appendSlice(allocator, value);
        try batch.offsets.append(allocator, @intCast(batch.bytes.items.len));
    }
}

/// Builds the leaves of `test_schema` in leaf order. Null slots hold zero, an
/// empty byte array, or zero bytes, as the decoder leaves them. The struct's
/// children have definition levels, and the struct is null where its level is 0.
fn buildTestLeaves(allocator: std.mem.Allocator, batches: *[test_leaves]reader_mod.ColumnChunk) !void {
    const all: [test_rows]bool = @splat(true);
    const nothing = [_]u16{};
    const i16_valid = [_]bool{ true, false, true, true, false, true, true, true, true };
    const u8_valid = [_]bool{ true, true, true, false, true, true, false, true, true };
    const i64_valid = [_]bool{ false, true, true, true, false, true, true, true, false };
    const f64_valid = [_]bool{ true, true, false, true, true, true, true, false, true };
    const flag_valid = [_]bool{ true, true, true, true, false, true, true, true, true };
    const text_valid = [_]bool{ true, true, false, true, true, true, true, true, false };
    const blob_valid = [_]bool{ true, false, true, true, true, true, true, true, true };
    const fixed_valid = [_]bool{ true, true, true, false, true, true, true, true, true };
    const dec_valid = [_]bool{ true, true, false, true, true, true, true, true, true };
    const ts_valid = [_]bool{ true, false, true, true, true, true, true, true, true };

    const group = [_]bool{ true, true, false, true, true, true, false, true, true };
    const group_i32 = [_]bool{ true, false, true, true, false, true, true, true, true };
    const group_text = [_]bool{ true, true, false, true, true, false, true, true, true };
    var group_i32_levels: [test_rows]u16 = undefined;
    var group_text_levels: [test_rows]u16 = undefined;
    for (0..test_rows) |i| {
        group_i32_levels[i] = if (!group[i]) 0 else if (group_i32[i]) 2 else 1;
        group_text_levels[i] = if (!group[i]) 0 else if (group_text[i]) 2 else 1;
    }

    batches[0] = try testLeaf(allocator, .int32, 0, 0, &all, &nothing);
    try appendTestValues(i32, allocator, &batches[0], &.{ 1, -2, 3, -4, 5, -6, 7, -8, 9 });
    batches[1] = try testLeaf(allocator, .int32, 0, 1, &i16_valid, &nothing);
    try appendTestValues(i32, allocator, &batches[1], &.{ 300, 0, -5, 7, 0, -2000, 100, 9, -9 });
    batches[2] = try testLeaf(allocator, .int32, 0, 1, &u8_valid, &nothing);
    try appendTestValues(i32, allocator, &batches[2], &.{ 0, 255, 1, 0, 7, 200, 0, 3, 4 });
    batches[3] = try testLeaf(allocator, .int64, 0, 1, &i64_valid, &nothing);
    try appendTestValues(i64, allocator, &batches[3], &.{ 0, 1 << 40, -7, 8, 0, 9, 10, 11, 0 });
    batches[4] = try testLeaf(allocator, .double, 0, 1, &f64_valid, &nothing);
    try appendTestValues(f64, allocator, &batches[4], &.{ 1.5, -2.25, 0, 3.0, 4.5, 5.5, 6.25, 0, 8.0 });
    batches[5] = try testLeaf(allocator, .boolean, 0, 1, &flag_valid, &nothing);
    try appendTestBools(allocator, &batches[5], &.{ true, false, true, true, false, true, false, true, true });
    batches[6] = try testLeaf(allocator, .byte_array, 0, 1, &text_valid, &nothing);
    try appendTestStrings(allocator, &batches[6], &.{ "abc", "", "", "\xc3\xa9", "xyz", "w\xc3\xb6rd", "n", "\xc3\x9f", "" });
    batches[7] = try testLeaf(allocator, .byte_array, 0, 1, &blob_valid, &nothing);
    try appendTestStrings(allocator, &batches[7], &.{ "\xff\x00", "", "\x80", "a", "bc", "", "\xc3", "xy", "z" });
    batches[8] = try testLeaf(allocator, .fixed_len_byte_array, 4, 1, &fixed_valid, &nothing);
    try appendTestValues(u8, allocator, &batches[8], &[_]u8{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 9, 9, 9, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5 });
    batches[9] = try testLeaf(allocator, .int32, 0, 1, &dec_valid, &nothing);
    try appendTestValues(i32, allocator, &batches[9], &.{ 12345, -1, 0, 99999, 7, -99999, 1, 2, 3 });
    batches[10] = try testLeaf(allocator, .int96, 0, 1, &ts_valid, &nothing);
    var timestamps: [test_rows][12]u8 = @splat(@as([12]u8, @splat(0)));
    for (0..test_rows) |i| {
        if (!ts_valid[i]) continue;
        std.mem.writeInt(i64, timestamps[i][0..8], @as(i64, @intCast(i + 1)) * 1000, .little);
        std.mem.writeInt(i32, timestamps[i][8..12], 2440588, .little);
    }
    try appendTestValues([12]u8, allocator, &batches[10], &timestamps);
    batches[11] = try testLeaf(allocator, .int32, 0, 2, &.{}, &group_i32_levels);
    try appendTestValues(i32, allocator, &batches[11], &.{ 10, 0, 0, 40, 0, 60, 0, 80, 90 });
    batches[12] = try testLeaf(allocator, .byte_array, 0, 2, &.{}, &group_text_levels);
    try appendTestStrings(allocator, &batches[12], &.{ "a", "bb", "", "ddd", "e", "", "", "h", "i" });
    batches[13] = try testLeaf(allocator, .int64, 0, 0, &all, &nothing);
    try appendTestValues(i64, allocator, &batches[13], &.{ 0, 100, 200, 300, 400, 500, 600, 700, 800 });
}

fn deinitTestLeaves(allocator: std.mem.Allocator, batches: *[test_leaves]reader_mod.ColumnChunk) void {
    for (batches) |*batch| batch.deinit(allocator);
}

/// Assembles rows `[start, start + rows)` of `batches`, one batch per leaf.
fn assembleRange(allocator: std.mem.Allocator, plan: *Plan, batches: *[test_leaves]reader_mod.ColumnChunk, start: usize, rows: usize) AssembleError!arrow.Array {
    for (plan.columns, 0..) |*column, i| column.* = .{ .batch = &batches[i], .entry = start, .entry_end = start + rows, .slot = start, .slot_end = start + rows };
    return assemble(allocator, plan, rows, null, &.{});
}

fn validAt(array: *const arrow.Array, i: usize) bool {
    const bitmap: [*]const u8 = @ptrCast(array.buffers.?[0] orelse return true);
    return (bitmap[i / 8] >> @intCast(i % 8)) & 1 == 1;
}

fn bytesOf(pointer: ?*const anyopaque, len: usize) []const u8 {
    const bytes: [*]const u8 = @ptrCast(pointer.?);
    return bytes[0..len];
}

/// Width in bytes of one value of an Arrow fixed-width format string.
fn formatWidth(format: []const u8) usize {
    if (std.mem.startsWith(u8, format, "w:")) return std.fmt.parseInt(usize, format[2..], 10) catch unreachable;
    if (std.mem.startsWith(u8, format, "d:")) return 16;
    if (std.mem.startsWith(u8, format, "ts")) return 8;
    if (std.mem.startsWith(u8, format, "tt")) return if (format[2] == 'm') 4 else 8;
    if (std.mem.startsWith(u8, format, "td")) return 4;
    return switch (format[0]) {
        'c', 'C' => 1,
        's', 'S', 'e' => 2,
        'i', 'I', 'f' => 4,
        'l', 'L', 'g' => 8,
        else => unreachable,
    };
}

/// Checks that `actual` equals `expected` in length, nulls, validity, and the
/// bytes each format defines, recursively.
fn expectSameArray(schema: *const arrow.Schema, expected: *const arrow.Array, actual: *const arrow.Array) !void {
    const format = std.mem.span(schema.format.?);
    const len: usize = @intCast(expected.length);
    try std.testing.expectEqual(expected.length, actual.length);
    try std.testing.expectEqual(expected.null_count, actual.null_count);
    try std.testing.expectEqual(expected.buffers.?[0] == null, actual.buffers.?[0] == null);
    for (0..len) |i| try std.testing.expectEqual(validAt(expected, i), validAt(actual, i));
    if (std.mem.eql(u8, format, "+s")) {
        try std.testing.expectEqual(expected.n_children, actual.n_children);
        for (0..@intCast(actual.n_children)) |i| try expectSameArray(schema.children.?[i], expected.children.?[i], actual.children.?[i]);
        return;
    }
    if (std.mem.eql(u8, format, "+l") or std.mem.eql(u8, format, "+m")) {
        try std.testing.expectEqual(expected.n_children, actual.n_children);
        const want_offsets: [*]align(1) const i32 = @ptrCast(expected.buffers.?[1].?);
        const got_offsets: [*]align(1) const i32 = @ptrCast(actual.buffers.?[1].?);
        for (0..len + 1) |i| try std.testing.expectEqual(want_offsets[i], got_offsets[i]);
        try expectSameArray(schema.children.?[0], expected.children.?[0], actual.children.?[0]);
        return;
    }
    const want = expected.buffers.?;
    const got = actual.buffers.?;
    if (std.mem.eql(u8, format, "b")) {
        try std.testing.expectEqualSlices(u8, bytesOf(want[1], (len + 7) / 8), bytesOf(got[1], (len + 7) / 8));
    } else if (std.mem.eql(u8, format, "z") or std.mem.eql(u8, format, "u")) {
        const want_offsets: [*]align(1) const i32 = @ptrCast(want[1].?);
        const got_offsets: [*]align(1) const i32 = @ptrCast(got[1].?);
        for (0..len + 1) |i| try std.testing.expectEqual(want_offsets[i], got_offsets[i]);
        const total: usize = @intCast(want_offsets[len]);
        try std.testing.expectEqualSlices(u8, bytesOf(want[2], total), bytesOf(got[2], total));
    } else {
        const width = formatWidth(format);
        try std.testing.expectEqualSlices(u8, bytesOf(want[1], len * width), bytesOf(got[1], len * width));
    }
}

test "[unit] - [record]: column copies match the per-record path on every flat leaf kind" {
    const allocator = std.testing.allocator;
    var batches: [test_leaves]reader_mod.ColumnChunk = @splat(.{});
    defer deinitTestLeaves(allocator, &batches);
    try buildTestLeaves(allocator, &batches);
    var plan = try Plan.init(allocator, &test_schema, test_leaves, null, null, &.{}, &.{});
    defer plan.deinit();
    var exported = try plan.exportSchema(allocator);
    defer exported.release.?(&exported);

    // The full range, and a slice that starts inside the struct's null run.
    for ([_][2]usize{ .{ 0, test_rows }, .{ 2, 6 } }) |range| {
        plan.by_column = true;
        var copied = try assembleRange(allocator, &plan, &batches, range[0], range[1]);
        defer if (copied.release) |release| release(&copied);
        plan.by_column = false;
        var reference = try assembleRange(allocator, &plan, &batches, range[0], range[1]);
        defer if (reference.release) |release| release(&reference);
        try expectSameArray(&exported, &reference, &copied);
    }
}

test "[failure] - [record]: the array comparison refuses a changed value" {
    const allocator = std.testing.allocator;
    var batches: [test_leaves]reader_mod.ColumnChunk = @splat(.{});
    defer deinitTestLeaves(allocator, &batches);
    try buildTestLeaves(allocator, &batches);
    var plan = try Plan.init(allocator, &test_schema, test_leaves, null, null, &.{}, &.{});
    defer plan.deinit();
    var exported = try plan.exportSchema(allocator);
    defer exported.release.?(&exported);
    var reference = try assembleRange(allocator, &plan, &batches, 0, test_rows);
    defer if (reference.release) |release| release(&reference);
    var changed = try assembleRange(allocator, &plan, &batches, 0, test_rows);
    defer if (changed.release) |release| release(&changed);
    // The first leaf is the required int32 column; this flips the low bit of its first value.
    const values: [*]u8 = @ptrCast(@constCast(changed.children.?[0].buffers.?[1].?));
    values[0] ^= 1;
    try std.testing.expectError(error.TestExpectedEqual, expectSameArray(&exported, &reference, &changed));
}

test "[edge] - [record]: narrowInt32 accepts the bounds of each narrow type and refuses one past them" {
    inline for (.{ i8, u8, i16, u16 }) |T| {
        const low: i32 = if (@typeInfo(T).int.signedness == .signed) std.math.minInt(T) else 0;
        const high: i32 = std.math.maxInt(T);
        // Eleven values: one vector of eight, then a three-value tail, with the bounds in both.
        const values = [_]i32{ low, high, 0, low, high, high, low, 1, low, high, 0 };
        var source: [values.len * 4]u8 = undefined;
        var out: [values.len]T = undefined;
        for (values, 0..) |value, i| std.mem.writeInt(i32, source[i * 4 ..][0..4], value, .little);
        try std.testing.expect(narrowInt32(T, &out, &source));
        for (values, out) |value, item| try std.testing.expectEqual(value, @as(i32, item));
        // One value past either bound, in a vector lane and in the tail.
        for ([_]usize{ 5, 9 }) |at| {
            for ([_]i32{ high + 1, low - 1 }) |past| {
                var changed = values;
                changed[at] = past;
                for (changed, 0..) |value, i| std.mem.writeInt(i32, source[i * 4 ..][0..4], value, .little);
                try std.testing.expect(!narrowInt32(T, &out, &source));
            }
        }
    }
}

test "[unit] - [record]: a flat struct's children are null where the struct is" {
    const allocator = std.testing.allocator;
    var batches: [test_leaves]reader_mod.ColumnChunk = @splat(.{});
    defer deinitTestLeaves(allocator, &batches);
    try buildTestLeaves(allocator, &batches);
    var plan = try Plan.init(allocator, &test_schema, test_leaves, null, null, &.{}, &.{});
    defer plan.deinit();
    var array = try assembleRange(allocator, &plan, &batches, 0, test_rows);
    defer if (array.release) |release| release(&array);
    // Group rows 2 and 6 are null, and so are their children there. Each child
    // also has its own nulls: rows 1 and 4 for the INT32, row 5 for the text.
    const group = array.children.?[11];
    try std.testing.expectEqual(@as(i64, 2), group.null_count);
    const inner = group.children.?[0];
    const text = group.children.?[1];
    try std.testing.expectEqual(@as(i64, 4), inner.null_count);
    try std.testing.expectEqual(@as(i64, 3), text.null_count);
    try std.testing.expect(!validAt(inner, 2) and !validAt(inner, 6) and !validAt(text, 2) and !validAt(text, 6));
    try std.testing.expect(validAt(inner, 0) and validAt(text, 0));
    // The INT16 column keeps its two-byte values.
    const i16_values: [*]align(1) const i16 = @ptrCast(array.children.?[1].buffers.?[1].?);
    try std.testing.expectEqual(@as(i16, -2000), i16_values[5]);
}

test "[failure] - [record]: refuses invalid UTF-8 values on both paths" {
    const allocator = std.testing.allocator;
    const text_schema = [_]metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "text", .physical_type = .byte_array, .repetition = .optional, .logical_type = .string },
    };
    for ([_][2][]const u8{ .{ "\xc3", "\xa9" }, .{ "ok", "\xff" } }) |values| {
        var batch = try testLeaf(allocator, .byte_array, 0, 1, &.{ true, true }, &.{});
        defer batch.deinit(allocator);
        try appendTestStrings(allocator, &batch, &values);
        var batches = [_]reader_mod.ColumnChunk{batch};
        var plan = try Plan.init(allocator, &text_schema, 1, null, null, &.{}, &.{});
        defer plan.deinit();
        for ([_]bool{ true, false }) |by_column| {
            plan.by_column = by_column;
            for (plan.columns, 0..) |*column, i| column.* = .{ .batch = &batches[i], .entry = 0, .entry_end = 2, .slot = 0, .slot_end = 2 };
            try std.testing.expectError(error.InvalidArray, assemble(allocator, &plan, 2, null, &.{}));
        }
    }
}

test "[failure] - [record]: refuses a null struct whose child holds a value on both paths" {
    const allocator = std.testing.allocator;
    const group_schema = [_]metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "group", .repetition = .optional, .num_children = 2 },
        .{ .name = "a", .physical_type = .int32, .repetition = .optional },
        .{ .name = "b", .physical_type = .int32, .repetition = .optional },
    };
    // Row 0 has the struct null (its first child's level is 0), but the second child holds a value.
    var a = try testLeaf(allocator, .int32, 0, 2, &.{}, &.{ 0, 2, 1 });
    defer a.deinit(allocator);
    try appendTestValues(i32, allocator, &a, &.{ 0, 2, 0 });
    var b = try testLeaf(allocator, .int32, 0, 2, &.{}, &.{ 2, 2, 1 });
    defer b.deinit(allocator);
    try appendTestValues(i32, allocator, &b, &.{ 5, 6, 0 });
    var batches = [_]reader_mod.ColumnChunk{ a, b };
    var plan = try Plan.init(allocator, &group_schema, 2, null, null, &.{}, &.{});
    defer plan.deinit();
    for ([_]bool{ true, false }) |by_column| {
        plan.by_column = by_column;
        for (plan.columns, 0..) |*column, i| column.* = .{ .batch = &batches[i], .entry = 0, .entry_end = 3, .slot = 0, .slot_end = 3 };
        try std.testing.expectError(error.InvalidMetadata, assemble(allocator, &plan, 3, null, &.{}));
    }
}

fn assembleFixture(allocator: std.mem.Allocator, batches: *[test_leaves]reader_mod.ColumnChunk) !void {
    var plan = try Plan.init(allocator, &test_schema, test_leaves, null, null, &.{}, &.{});
    defer plan.deinit();
    var array = try assembleRange(allocator, &plan, batches, 2, 6);
    if (array.release) |release| release(&array);
}

test "[failure] - [record]: flat assembly survives every allocation failure" {
    const allocator = std.testing.allocator;
    var batches: [test_leaves]reader_mod.ColumnChunk = @splat(.{});
    defer deinitTestLeaves(allocator, &batches);
    try buildTestLeaves(allocator, &batches);
    try std.testing.checkAllAllocationFailures(allocator, assembleFixture, .{&batches});
}

/// A repeated int32 leaf from its level entries. `values` holds one value per
/// slot, which is one per entry at or above `element_def`; a slot is valid where
/// its definition level is `max_def`.
fn repeatedLeaf(allocator: std.mem.Allocator, max_def: u16, max_rep: u16, element_def: u16, defs: []const u16, reps: []const u16, values: []const i32) !reader_mod.ColumnChunk {
    var batch: reader_mod.ColumnChunk = .{ .physical_type = .int32, .max_definition_level = max_def, .max_repetition_level = max_rep, .element_definition_level = element_def, .len = defs.len };
    try batch.def_levels.appendSlice(allocator, defs);
    try batch.rep_levels.appendSlice(allocator, reps);
    var slots: usize = 0;
    var records: usize = 0;
    for (defs, reps) |d, r| {
        slots += @intFromBool(d >= element_def);
        records += @intFromBool(r == 0);
    }
    if (slots != values.len) return error.InvalidTestData;
    batch.value_count = slots;
    batch.row_count = records;
    try batch.validity_bits.resize(allocator, (slots + 7) / 8);
    @memset(batch.validity_bits.items, 0);
    var slot: usize = 0;
    for (defs) |d| {
        if (d < element_def) continue;
        const valid = d == max_def;
        setBit(batch.validity_bits.items, slot, valid);
        batch.null_slots += @intFromBool(!valid);
        slot += 1;
    }
    batch.null_entries = batch.null_slots;
    try batch.value_bytes.appendSlice(allocator, std.mem.sliceAsBytes(values));
    return batch;
}

/// The leaf range of records `[from, to)` of a repeated batch: its entries and
/// slots, counted from the record starts. Records start at repetition level 0.
fn recordColumn(batch: *const reader_mod.ColumnChunk, from: usize, to: usize) LeafWindow {
    var column: LeafWindow = .{ .batch = batch, .entry = batch.len, .entry_end = batch.len, .slot = batch.value_count, .slot_end = batch.value_count };
    var record: usize = 0;
    var slot: usize = 0;
    for (0..batch.len) |entry| {
        if (batch.rep_levels.items[entry] == 0) {
            if (record == from) {
                column.entry = entry;
                column.slot = slot;
            }
            if (record == to) {
                column.entry_end = entry;
                column.slot_end = slot;
                break;
            }
            record += 1;
        }
        slot += @intFromBool(batch.def_levels.items[entry] >= batch.element_definition_level);
    }
    return column;
}

/// Assembles the record ranges of `batches` with the bulk path and with the
/// per-record reference, and checks that both give the same arrays.
fn expectBulkMatchesReference(allocator: std.mem.Allocator, schema: []const metadata.SchemaNode, batches: []reader_mod.ColumnChunk, records: usize) !void {
    var plan = try Plan.init(allocator, schema, batches.len, null, null, &.{}, &.{});
    defer plan.deinit();
    var exported = try plan.exportSchema(allocator);
    defer exported.release.?(&exported);
    for ([_][2]usize{ .{ 0, records }, .{ 0, 2 }, .{ 2, records }, .{ 1, 3 } }) |range| {
        var copied: arrow.Array = undefined;
        var reference: arrow.Array = undefined;
        for ([_]bool{ true, false }) |by_column| {
            plan.by_column = by_column;
            for (plan.columns, batches) |*column, *batch| column.* = recordColumn(batch, range[0], range[1]);
            const array = try assemble(allocator, &plan, range[1] - range[0], null, &.{});
            if (by_column) copied = array else reference = array;
        }
        defer if (copied.release) |release| release(&copied);
        defer if (reference.release) |release| release(&reference);
        try expectSameArray(&exported, &reference, &copied);
    }
}

/// The offsets of a list or map array, as `count + 1` values.
fn offsetsOf(array: *const arrow.Array, count: usize) []const i32 {
    const offsets: [*]const i32 = @ptrCast(@alignCast(array.buffers.?[1].?));
    return offsets[0 .. count + 1];
}

test "[unit] - [record]: a list's offsets and elements match the per-record path" {
    const allocator = std.testing.allocator;
    // Rows: null, empty, [1, null, 3], empty, [null], [7].
    const schema = [_]metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "xs", .repetition = .optional, .num_children = 1, .logical_type = .list },
        .{ .name = "list", .repetition = .repeated, .num_children = 1 },
        .{ .name = "element", .physical_type = .int32, .repetition = .optional },
    };
    var batches = [_]reader_mod.ColumnChunk{try repeatedLeaf(allocator, 3, 1, 2, &.{ 0, 1, 3, 2, 3, 1, 2, 3 }, &.{ 0, 0, 0, 1, 1, 0, 0, 0 }, &.{ 1, 0, 3, 0, 7 })};
    defer batches[0].deinit(allocator);
    try expectBulkMatchesReference(allocator, &schema, &batches, 6);

    var plan = try Plan.init(allocator, &schema, 1, null, null, &.{}, &.{});
    defer plan.deinit();
    plan.columns[0] = recordColumn(&batches[0], 0, 6);
    var array = try assemble(allocator, &plan, 6, null, &.{});
    defer if (array.release) |release| release(&array);
    const list = array.children.?[0];
    try std.testing.expectEqualSlices(i32, &.{ 0, 0, 0, 3, 3, 4, 5 }, offsetsOf(list, 6));
    try std.testing.expectEqual(@as(i64, 1), list.null_count);
    try std.testing.expectEqual(@as(i64, 2), list.children.?[0].null_count);
}

test "[unit] - [record]: a list of nullable structs matches the per-record path" {
    const allocator = std.testing.allocator;
    // Rows: null list, [{a: 1, b: 2}, null], empty, [{a: null, b: 5}].
    const schema = [_]metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "xs", .repetition = .optional, .num_children = 1, .logical_type = .list },
        .{ .name = "list", .repetition = .repeated, .num_children = 1 },
        .{ .name = "element", .repetition = .optional, .num_children = 2 },
        .{ .name = "a", .physical_type = .int32, .repetition = .optional },
        .{ .name = "b", .physical_type = .int32, .repetition = .optional },
    };
    var batches = [_]reader_mod.ColumnChunk{
        try repeatedLeaf(allocator, 4, 1, 2, &.{ 0, 4, 2, 1, 3 }, &.{ 0, 0, 1, 0, 0 }, &.{ 1, 0, 0 }),
        try repeatedLeaf(allocator, 4, 1, 2, &.{ 0, 4, 2, 1, 4 }, &.{ 0, 0, 1, 0, 0 }, &.{ 2, 0, 5 }),
    };
    defer for (&batches) |*batch| batch.deinit(allocator);
    try expectBulkMatchesReference(allocator, &schema, &batches, 4);

    var plan = try Plan.init(allocator, &schema, 2, null, null, &.{}, &.{});
    defer plan.deinit();
    for (plan.columns, &batches) |*column, *batch| column.* = recordColumn(batch, 0, 4);
    var array = try assemble(allocator, &plan, 4, null, &.{});
    defer if (array.release) |release| release(&array);
    const list = array.children.?[0];
    try std.testing.expectEqualSlices(i32, &.{ 0, 0, 2, 2, 3 }, offsetsOf(list, 4));
    try std.testing.expectEqual(@as(i64, 1), list.null_count);
    const element = list.children.?[0];
    try std.testing.expectEqual(@as(i64, 1), element.null_count);
    try std.testing.expectEqual(@as(i64, 2), element.children.?[0].null_count);
    try std.testing.expectEqual(@as(i64, 1), element.children.?[1].null_count);
}

test "[failure] - [record]: a list of nullable structs refuses a null struct whose child holds a value" {
    const allocator = std.testing.allocator;
    const schema = [_]metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "xs", .repetition = .optional, .num_children = 1, .logical_type = .list },
        .{ .name = "list", .repetition = .repeated, .num_children = 1 },
        .{ .name = "element", .repetition = .optional, .num_children = 2 },
        .{ .name = "a", .physical_type = .int32, .repetition = .optional },
        .{ .name = "b", .physical_type = .int32, .repetition = .optional },
    };
    // The null struct of row 1 has its second child at definition 3, above the struct's 2.
    var batches = [_]reader_mod.ColumnChunk{
        try repeatedLeaf(allocator, 4, 1, 2, &.{ 0, 4, 2, 1, 3 }, &.{ 0, 0, 1, 0, 0 }, &.{ 1, 0, 0 }),
        try repeatedLeaf(allocator, 4, 1, 2, &.{ 0, 4, 3, 1, 4 }, &.{ 0, 0, 1, 0, 0 }, &.{ 2, 0, 5 }),
    };
    defer for (&batches) |*batch| batch.deinit(allocator);
    var plan = try Plan.init(allocator, &schema, 2, null, null, &.{}, &.{});
    defer plan.deinit();
    for ([_]bool{ true, false }) |by_column| {
        plan.by_column = by_column;
        for (plan.columns, &batches) |*column, *batch| column.* = recordColumn(batch, 0, 4);
        try std.testing.expectError(error.InvalidMetadata, assemble(allocator, &plan, 4, null, &.{}));
    }
}

test "[unit] - [record]: a list of lists matches the per-record path" {
    const allocator = std.testing.allocator;
    // Rows: null, empty, [[1, 2], null, []], [[5]], [[null]].
    const schema = [_]metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "xss", .repetition = .optional, .num_children = 1, .logical_type = .list },
        .{ .name = "list", .repetition = .repeated, .num_children = 1 },
        .{ .name = "inner", .repetition = .optional, .num_children = 1, .logical_type = .list },
        .{ .name = "list", .repetition = .repeated, .num_children = 1 },
        .{ .name = "element", .physical_type = .int32, .repetition = .optional },
    };
    var batches = [_]reader_mod.ColumnChunk{try repeatedLeaf(allocator, 5, 2, 4, &.{ 0, 1, 5, 5, 2, 3, 5, 4 }, &.{ 0, 0, 0, 2, 1, 1, 0, 0 }, &.{ 1, 2, 5, 0 })};
    defer batches[0].deinit(allocator);
    try expectBulkMatchesReference(allocator, &schema, &batches, 5);

    var plan = try Plan.init(allocator, &schema, 1, null, null, &.{}, &.{});
    defer plan.deinit();
    plan.columns[0] = recordColumn(&batches[0], 0, 5);
    var array = try assemble(allocator, &plan, 5, null, &.{});
    defer if (array.release) |release| release(&array);
    const outer = array.children.?[0];
    try std.testing.expectEqualSlices(i32, &.{ 0, 0, 0, 3, 4, 5 }, offsetsOf(outer, 5));
    const inner = outer.children.?[0];
    try std.testing.expectEqualSlices(i32, &.{ 0, 2, 2, 2, 3, 4 }, offsetsOf(inner, 5));
    try std.testing.expectEqual(@as(i64, 1), inner.null_count);
}
