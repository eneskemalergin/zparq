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
//! (see `predicate.zig`). A row group whose statistics rule out the filter is
//! not read, and a page whose index entry rules it out is not read in any
//! selected leaf. The stream still returns every row of the ranges it reads,
//! so a batch may hold rows that do not match. Each range starts at its first
//! row in every leaf: a leaf seeks to the page holding that row, and drops the
//! rows of that page before it.

const std = @import("std");

const arrow = @import("arrow.zig");
const batch_mod = @import("batch.zig");
const bits = @import("bits.zig");
const budget_mod = @import("budget.zig");
const codec = @import("codec.zig");
const decode = @import("decode.zig");
const level_bits = @import("levels.zig");
const metadata = @import("metadata.zig");
const page_reader = @import("page_reader.zig");
const predicate = @import("predicate.zig");
const reader_mod = @import("reader.zig");
const record = @import("record.zig");
const stream = @import("stream.zig");

const ColumnChunk = batch_mod.ColumnChunk;
const PageReader = page_reader.PageReader;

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
    filter: []const predicate.Term = &.{},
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
pub const default_decode_base_bytes = 64 * 1024 * 1024;
pub const default_decode_leaf_bytes = 4 * 1024 * 1024;

pub const Error = page_reader.Error || record.Error || metadata.Error || predicate.Error || error{ InvalidOptions, OutputTooLarge, CursorFailed, IndexTooLarge, RowOutOfRange };

/// Errors of `readRowGroup` and `readRowGroupFields`. A group over its budget
/// fails with `OutputTooLarge`, `PageTooLarge`, or `DecodeTooLarge`, and an
/// invalid selection with `InvalidSchema`.
pub const RowGroupError = Error;

/// The error of an index parse: `IndexTooLarge` when its parsed form went past
/// the index budget, and the parser's own error otherwise.
fn indexError(err: metadata.Error, budget: *const budget_mod.Budget) Error {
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
    columns: []const stream.ColumnView = &.{},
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
    ahead: page_reader.ReadAhead = .{},
    views: []stream.ColumnView,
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
    filter: []predicate.Term,
    filter_columns: []usize,
    /// Row spans of the group `range_group` that may match the filter, and the
    /// index of the next one to read.
    ranges: std.ArrayList(predicate.Interval) = .empty,
    range_pos: usize = 0,
    range_group: usize = 0,
    /// The ranges of the loaded segment: one of `ranges`, or all of them with `gather`.
    segment: []const predicate.Interval = &.{},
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
    plan: ?record.Plan = null,
    /// Storage of released Arrow batches, reused by the next batch. Created on first use.
    pool: ?*record.Pool = null,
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
        const array = try record.assemble(stream_reader.allocator, plan, rows, pool, taken);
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
    fn ensurePool(stream_reader: *RecordBatchReader, plan: *const record.Plan) error{OutOfMemory}!*record.Pool {
        if (stream_reader.pool == null) stream_reader.pool = try record.Pool.create(stream_reader.allocator, plan.adopt_leaves.len);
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

    fn ensurePlan(stream_reader: *RecordBatchReader) record.Error!*record.Plan {
        if (stream_reader.plan == null) {
            var plan = try record.Plan.init(stream_reader.allocator, stream_reader.reader.metadata.schema, stream_reader.reader.metadata.columns.len, stream_reader.fields, stream_reader.columns, stream_reader.dictionary, stream_reader.view_fields);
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
                var pages = try page_reader.PageReader.init(stream_reader.reader, group, leaf.column);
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
            const both = try predicate.intersect(allocator, stream_reader.ranges.items, spans);
            defer allocator.free(both);
            stream_reader.ranges.clearRetainingCapacity();
            try stream_reader.ranges.appendSlice(allocator, both);
            if (stream_reader.ranges.items.len == 0) return;
        }
    }

    /// The spans of `group` that may match `term` on leaf `column`, from its
    /// statistics and page index. The caller frees the result.
    fn termSpans(stream_reader: *RecordBatchReader, group: usize, term: predicate.Term, column: usize, rows: u64) Error![]predicate.Interval {
        const allocator = stream_reader.allocator;
        const reader = stream_reader.reader;
        const meta = &reader.metadata;
        const chunk = meta.row_groups[group].columns[column];
        const leaf = meta.columns[column];
        const kind = predicate.columnOf(leaf, meta.schema[leaf.node]);
        const order = statsOrder(meta.column_orders, column, leaf.physical_type);
        if (!predicate.mayMatch(term.op, kind, boundsOf(chunk.statistics, rows, order))) return allocator.alloc(predicate.Interval, 0);
        const index_location = chunk.column_index orelse return wholeGroup(allocator, rows);
        const offset_location = chunk.offset_index orelse return wholeGroup(allocator, rows);
        // The parsed index borrows its bounds from the index bytes, so it lives
        // in an arena and is read before the next index read reuses the buffers.
        var arena = std.heap.ArenaAllocator.init(allocator);
        defer arena.deinit();
        const index_bytes = try reader.indexBytes(&stream_reader.index_bytes, index_location);
        var index_budget: budget_mod.Budget = .{ .used = 0, .limit = reader.options.max_index_bytes };
        var index_charge: budget_mod.Allocator = .{ .backing = arena.allocator(), .budget = &index_budget };
        const index = metadata.parseColumnIndex(index_charge.allocator(), index_bytes) catch |err| return indexError(err, &index_budget);
        const offset_bytes = try reader.indexBytes(&stream_reader.offset_bytes, offset_location);
        var offset_budget: budget_mod.Budget = .{ .used = 0, .limit = reader.options.max_index_bytes };
        var offset_charge: budget_mod.Allocator = .{ .backing = arena.allocator(), .budget = &offset_budget };
        const locations = metadata.parseOffsetIndex(offset_charge.allocator(), offset_bytes) catch |err| return indexError(err, &offset_budget);
        if (locations.len == 0 or locations.len != index.null_pages.len) return wholeGroup(allocator, rows);
        return predicate.pageRanges(allocator, term.op, kind, rows, locations, index, order);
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
            var budget: budget_mod.Budget = .{ .used = 0, .limit = stream_reader.reader.options.max_index_bytes };
            var charge: budget_mod.Allocator = .{ .backing = stream_reader.allocator, .budget = &budget };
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
    fn enterLeaf(stream_reader: *RecordBatchReader, index: usize) Error!page_reader.Limits {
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
        var total: u128 = stream_reader.remapBytes() + stream_reader.step.stepBytes() + stream_reader.index_bytes.capacity + stream_reader.offset_bytes.capacity + @as(u128, stream_reader.ranges.capacity) * @sizeOf(predicate.Interval);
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
        const filter = try allocator.dupe(predicate.Term, options.filter);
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
        const views = try allocator.alloc(stream.ColumnView, leaf_total);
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
pub fn readRowGroup(allocator: std.mem.Allocator, reader: *reader_mod.Reader, group: usize) RowGroupError!arrow.Export {
    return readGroup(allocator, reader, group, null, group_bytes);
}

/// Reads one row group with the top-level fields `fields`, in the order given.
/// Indices must be distinct, and only their physical leaves are decoded. An
/// empty selection returns the row count with no fields. Schema annotations are
/// validated before projection, including annotations on excluded fields. The
/// group is one batch: when its logical output exceeds the group budget, the
/// call fails with `OutputTooLarge` and returns no part of the group.
pub fn readRowGroupFields(allocator: std.mem.Allocator, reader: *reader_mod.Reader, group: usize, fields: []const usize) RowGroupError!arrow.Export {
    for (fields, 0..) |field, i| {
        if (std.mem.indexOfScalar(usize, fields[0..i], field) != null) return error.InvalidSchema;
    }
    return readGroup(allocator, reader, group, fields, group_bytes);
}

/// Reads group `group` as one batch under `budget`. `fields` null selects every
/// field. A group without rows, or an empty selection, has no batch to return.
fn readGroup(allocator: std.mem.Allocator, reader: *reader_mod.Reader, group: usize, fields: ?[]const usize, budget: usize) RowGroupError!arrow.Export {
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
    var plan = try record.Plan.init(allocator, reader.metadata.schema, reader.metadata.columns.len, selection, null, &.{}, &.{});
    defer plan.deinit();
    const batches = try allocator.alloc(batch_mod.ColumnChunk, plan.leaf_columns.len);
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
    var array = try record.assemble(allocator, &plan, rows, null, &.{});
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
fn checkFilter(allocator: std.mem.Allocator, reader: *const reader_mod.Reader, terms: []const predicate.Term) Error![]usize {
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
        try predicate.check(term, predicate.columnOf(leaf, schema[leaf.node]));
    }
    return columns;
}

/// The order that the column order of leaf `column` gives its min and max. A
/// file without column orders, an order this reader does not know, and
/// IEEE 754 total order on a leaf that is not a float give `unordered`, so
/// their bounds are never used.
fn statsOrder(orders: []const metadata.ColumnOrder, column: usize, physical: metadata.PhysicalType) predicate.Order {
    if (column >= orders.len) return .unordered;
    return switch (orders[column]) {
        .type_defined => .type_defined,
        .ieee_754_total => if (physical == .float or physical == .double) .ieee_754_total else .unordered,
        .int96_timestamp, .unrecognized => .unordered,
    };
}

/// The bounds a chunk's statistics give for `rows` rows.
fn boundsOf(statistics: ?metadata.Statistics, rows: u64, order: predicate.Order) predicate.Bounds {
    const stats = statistics orelse return .{ .rows = rows, .order = order };
    return .{
        .rows = rows,
        .nulls = if (stats.null_count) |count| predicate.countOf(count, rows) else null,
        .min = stats.min_value,
        .max = stats.max_value,
        .order = order,
    };
}

fn wholeGroup(allocator: std.mem.Allocator, rows: u64) Error![]predicate.Interval {
    const whole = try allocator.alloc(predicate.Interval, 1);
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
    while (index + level_bits.block <= batch.len) : (index += level_bits.block) {
        const starts = level_bits.countZero(batch.rep_levels.items[index..][0..level_bits.block]);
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
    const entries = 1 + level_bits.indexOfZero(batch.rep_levels.items[first + 1 .. batch.len], records - from.records);
    const slots = level_bits.countAtLeast(batch.def_levels.items[first..][0..entries], batch.element_definition_level);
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
fn stepOver(leaf: *Leaf, segment: []const predicate.Interval, want: usize) usize {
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
fn sift(leaf: *Leaf, segment: []const predicate.Interval, from: usize, slot: usize) Error!void {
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
            walk.block_end = @min(walk.block + level_bits.block, walk.repetitions.len);
            walk.starts = level_bits.atMost(walk.repetitions[walk.block..walk.block_end], 0);
            walk.slots = level_bits.atLeast(walk.definitions[walk.block..walk.block_end], walk.element_definition);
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
    window.null_entries = if (window.definitionLevels()) |levels| window.len - level_bits.countAtLeast(levels, window.max_definition_level) else end.slot - if (window.max_definition_level > 0) bits.count(window.validity_bits.items, 0, end.slot) else end.slot;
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
    window.null_entries = if (window.definitionLevels()) |levels| window.len - level_bits.countAtLeast(levels, window.max_definition_level) else window.null_slots;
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
        dst.null_entries += entry_to - entry_from - level_bits.countAtLeast(definitions[entry_from..entry_to], src.max_definition_level);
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

test "[unit] - [record batch]: only TYPE_ORDER and IEEE total order on a float give usable bounds" {
    const orders = [_]metadata.ColumnOrder{ .type_defined, .ieee_754_total, .ieee_754_total, .int96_timestamp, .unrecognized };
    try std.testing.expectEqual(predicate.Order.type_defined, statsOrder(&orders, 0, .int64));
    try std.testing.expectEqual(predicate.Order.ieee_754_total, statsOrder(&orders, 1, .double));
    try std.testing.expectEqual(predicate.Order.ieee_754_total, statsOrder(&orders, 2, .float));
    // IEEE total order on an integer, an INT96 order, an unknown order, and a leaf without an order are never used.
    try std.testing.expectEqual(predicate.Order.unordered, statsOrder(&orders, 1, .int64));
    try std.testing.expectEqual(predicate.Order.unordered, statsOrder(&orders, 3, .int96));
    try std.testing.expectEqual(predicate.Order.unordered, statsOrder(&orders, 4, .int64));
    try std.testing.expectEqual(predicate.Order.unordered, statsOrder(&orders, 5, .double));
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
        const slot = if (nested) level_bits.countAtLeast(window.def_levels.items[0..entry], 2) else entry;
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
