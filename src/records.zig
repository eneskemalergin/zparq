//! Whole records of several columns: the stream that reads them in batches, the Arrow arrays that
//! hold them, and the filters that leave out row groups and pages.
//!
//! A `RecordBatchReader` borrows its reader. Each leaf decodes into a window of its own, and a
//! batch takes the records that are complete in all of them, so none is ever split. What `next`
//! returns lies in the windows and is valid until the next call. An array of `nextArray` owns its
//! storage: it takes over the windows of leaves that Arrow stores alike, and the stream decodes
//! into them again once the array is released. After an error the stream gives `CursorFailed` until
//! it is rewound.
//!
//! A filter only leaves out what the statistics prove to hold no match, so a batch may hold rows
//! that do not match. Statistics that are missing or malformed leave out nothing.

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

const max_step = 8192;
const first_step = 256;

pub const RowRange = struct { group: usize, start: u64, end: u64 };

pub const RecordBatchReaderOptions = struct {
    fields: []const usize = &.{},
    columns: []const usize = &.{},
    dictionary_fields: []const usize = &.{},
    view_fields: []const usize = &.{},
    row_groups: ?[]const usize = null,
    rows: ?[]const RowRange = null,
    gather: bool = false,
    filter: []const Term = &.{},
    large_offsets: bool = false,
    max_rows: usize = 65_536,
    max_output_bytes: usize = 8 * 1024 * 1024,
    max_stored_page_bytes: usize = 64 * 1024 * 1024,
    max_header_bytes: usize = 16 * 1024 * 1024,
    max_decode_bytes: ?usize = null,
};

const default_decode_base_bytes = 64 * 1024 * 1024;
const default_decode_leaf_bytes = 4 * 1024 * 1024;

pub const Error = decode.ReadError || AssembleError || metadata.Error || PredicateError || error{ InvalidOptions, OutputTooLarge, CursorFailed, IndexTooLarge, RowOutOfRange };

pub const RecordBatch = struct {
    rows: usize = 0,
    columns: []const reader_mod.ColumnView = &.{},
};

const Limits = struct {
    max_rows: usize,
    max_output_bytes: usize,
    max_stored_page_bytes: usize,
    max_header_bytes: usize,
    max_decode_bytes: usize,
};

const Place = struct {
    entry: usize = 0,
    slot: usize = 0,

    fn after(place: Place, count: Place) Place {
        return .{ .entry = place.entry + count.entry, .slot = place.slot + count.slot };
    }

    fn endOf(batch: *const ColumnChunk) Place {
        return .{ .entry = batch.len, .slot = batch.value_count };
    }
};

const Leaf = struct {
    column: usize,
    pages: PageReader,
    at: Place = .{},
    batch_at: Place = .{},
    fits: Place = .{},
    tried: Place = .{},
    scanned: usize = 0,
    starts: usize = 0,
    out: ColumnChunk = .{},
    view: bool = false,
    taken: ?Capacity = null,
    locations: []metadata.PageLocation = &.{},
    locations_group: ?usize = null,
    row: u64 = 0,
    range: usize = 0,
    started: bool = false,
    keeps: bool = false,

    fn deinit(leaf: *Leaf, allocator: std.mem.Allocator) void {
        leaf.pages.deinit();
        leaf.out.deinit(allocator);
        allocator.free(leaf.locations);
        leaf.* = undefined;
    }

    fn startAt(leaf: *Leaf, place: Place) void {
        leaf.at = place;
        leaf.fits = .{};
        leaf.scanned = 0;
        leaf.starts = 0;
    }

    fn heldBytes(leaf: *const Leaf) usize {
        return leaf.pages.heldBytes() + decode.batchBytes(&leaf.out) + leaf.locations.len * @sizeOf(metadata.PageLocation);
    }
};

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

pub fn schemaOf(allocator: std.mem.Allocator, reader: *const reader_mod.Reader) Error!arrow.Schema {
    var plan: Plan = try .init(allocator, reader.metadata.schema, reader.metadata.columns.len, .{});
    defer plan.deinit();
    return plan.exportSchema(allocator);
}

pub const RecordBatchReader = struct {
    allocator: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    reader: *const reader_mod.Reader,
    limits: Limits,
    leaves: []Leaf,
    views: []reader_mod.ColumnView,
    choice: Choice,
    filter: []const Term,
    filter_columns: []const usize,
    gather: bool,
    base_cost: usize,

    shared: decode.Shared = .{},
    index_bytes: std.ArrayList(u8) = .empty,
    offset_bytes: std.ArrayList(u8) = .empty,
    remap: std.ArrayList(u32) = .empty,
    retained: usize = 0,

    selection: std.ArrayList(RowRange),
    group_pos: usize = 0,
    ranges: std.ArrayList(Interval) = .empty,
    range_pos: usize = 0,
    range_group: usize = 0,
    segment: []const Interval = &.{},
    segment_whole: bool = true,
    segment_range: usize = 0,
    segment_row: u64 = 0,
    segment_left: usize = 0,
    at: ?struct { group: usize, row: u64 } = null,

    batch: RecordBatch = .{},
    batch_range: RowRange = .{ .group = 0, .start = 0, .end = 0 },
    failed: bool = false,
    plan: ?Plan = null,
    pool: ?*Pool = null,
    taken: []ColumnChunk = &.{},

    pub fn init(allocator: std.mem.Allocator, reader: *const reader_mod.Reader, options: RecordBatchReaderOptions) Error!RecordBatchReader {
        var result = try prepare(allocator, reader, options);
        errdefer result.deinit();
        if (options.dictionary_fields.len > 0 or options.view_fields.len > 0) _ = try result.ensurePlan();
        _ = try result.startSegment();
        return result;
    }

    fn prepare(allocator: std.mem.Allocator, reader: *const reader_mod.Reader, options: RecordBatchReaderOptions) Error!RecordBatchReader {
        if (options.max_rows == 0 or options.max_output_bytes == 0 or options.max_header_bytes == 0) return error.InvalidOptions;
        if (options.fields.len > 0 and options.columns.len > 0) return error.InvalidOptions;
        if (options.rows != null and options.row_groups != null) return error.InvalidOptions;
        if (options.dictionary_fields.len > 0 and options.max_rows > std.math.maxInt(i32)) return error.InvalidOptions;
        var arena: std.heap.ArenaAllocator = .init(allocator);
        errdefer arena.deinit();
        const kept = arena.allocator();
        const spans = try fieldSpans(kept, reader.metadata.schema);
        const columns = if (options.columns.len > 0) try markColumns(kept, options.columns, reader.metadata.columns.len) else null;
        const fields = try selectFields(kept, spans, options);
        try checkByteArrays(reader, spans, fields, options.dictionary_fields, error.DictionaryUnsupported);
        try checkByteArrays(reader, spans, fields, options.view_fields, error.ViewUnsupported);
        for (options.view_fields) |field| if (contains(options.dictionary_fields, field)) return error.InvalidOptions;
        const filter = try kept.dupe(Term, options.filter);
        const filter_columns = try checkFilter(kept, reader, spans, filter);
        var selection = try selectRanges(allocator, reader, options);
        errdefer selection.deinit(allocator);
        var leaf_count = options.columns.len;
        if (columns == null) for (fields) |field| {
            leaf_count += spans[field].end - spans[field].first;
        };
        var leaves: std.ArrayList(Leaf) = try .initCapacity(allocator, leaf_count);
        errdefer leaves.deinit(allocator);
        const views = try allocator.alloc(reader_mod.ColumnView, leaf_count);
        errdefer allocator.free(views);
        var base_cost: usize = 0;
        for (fields) |field| for (spans[field].first..spans[field].end) |column| {
            if (columns) |marked| if (!marked[column]) continue;
            const pages: PageReader = .{ .reader = reader, .allocator = allocator, .dictionary = contains(options.dictionary_fields, field) };
            leaves.appendAssumeCapacity(.{ .column = column, .pages = pages, .view = contains(options.view_fields, field) });
            if (reader.metadata.columns[column].physical_type == .byte_array) base_cost += 4;
        };
        const choice: Choice = .{
            .fields = fields,
            .columns = columns,
            .dictionary = try kept.dupe(usize, options.dictionary_fields),
            .views = try kept.dupe(usize, options.view_fields),
            .large_offsets = options.large_offsets,
        };
        return .{
            .allocator = allocator,
            .reader = reader,
            .limits = .{
                .max_rows = options.max_rows,
                .max_output_bytes = options.max_output_bytes,
                .max_stored_page_bytes = options.max_stored_page_bytes,
                .max_header_bytes = options.max_header_bytes,
                .max_decode_bytes = options.max_decode_bytes orelse default_decode_base_bytes +| leaves.items.len *| default_decode_leaf_bytes,
            },
            .leaves = leaves.items,
            .views = views,
            .choice = choice,
            .filter = filter,
            .filter_columns = filter_columns,
            .gather = options.gather,
            .base_cost = base_cost,
            .selection = selection,
            .arena = arena,
        };
    }

    pub fn deinit(stream_reader: *RecordBatchReader) void {
        const allocator = stream_reader.allocator;
        const page_allocator = stream_reader.reader.gpa;
        for (stream_reader.leaves) |*leaf| leaf.deinit(allocator);
        allocator.free(stream_reader.leaves);
        allocator.free(stream_reader.views);
        for (stream_reader.taken) |*window| window.deinit(allocator);
        stream_reader.shared.deinit(page_allocator);
        stream_reader.index_bytes.deinit(page_allocator);
        stream_reader.offset_bytes.deinit(page_allocator);
        stream_reader.remap.deinit(allocator);
        stream_reader.selection.deinit(allocator);
        stream_reader.ranges.deinit(allocator);
        if (stream_reader.plan) |*plan| plan.deinit();
        if (stream_reader.pool) |pool| {
            pool.close();
            pool.release();
        }
        stream_reader.arena.deinit();
        stream_reader.* = undefined;
    }

    pub fn rewind(stream_reader: *RecordBatchReader) void {
        if (stream_reader.failed or stream_reader.segment_left > 0) stream_reader.at = null else stream_reader.leaveSegment();
        stream_reader.group_pos = 0;
        stream_reader.range_pos = 0;
        stream_reader.ranges.clearRetainingCapacity();
        stream_reader.segment = &.{};
        stream_reader.segment_left = 0;
        stream_reader.failed = false;
    }

    pub fn selectRows(stream_reader: *RecordBatchReader, rows: []const RowRange) Error!void {
        try checkRows(stream_reader.reader, rows);
        try stream_reader.selection.ensureTotalCapacity(stream_reader.allocator, rows.len);
        stream_reader.selection.clearRetainingCapacity();
        stream_reader.selection.appendSliceAssumeCapacity(rows);
        stream_reader.rewind();
    }

    pub fn batchRange(stream_reader: *const RecordBatchReader) RowRange {
        return stream_reader.batch_range;
    }

    pub fn next(stream_reader: *RecordBatchReader) Error!?*const RecordBatch {
        if (!try stream_reader.advance()) return null;
        errdefer stream_reader.failed = true;
        const rows = stream_reader.batch.rows;
        for (stream_reader.leaves, stream_reader.views) |*leaf, *view| {
            const window = &leaf.pages.batch;
            if (window.max_repetition_level == 0 and !(window.dictionary and leaf.batch_at.slot != 0)) {
                view.* = .{ .batch = window, .offset = leaf.batch_at.slot, .len = rows };
                continue;
            }
            try copyRange(stream_reader.allocator, &leaf.out, window, leaf.batch_at, leaf.at, &stream_reader.remap);
            view.* = .{ .batch = &leaf.out, .offset = 0, .len = rows };
        }
        stream_reader.batch.columns = stream_reader.views;
        return &stream_reader.batch;
    }

    fn advance(stream_reader: *RecordBatchReader) Error!bool {
        if (stream_reader.failed) return error.CursorFailed;
        errdefer stream_reader.failed = true;
        for (stream_reader.leaves) |*leaf| {
            leaf.out.clear();
            clearTaken(leaf);
        }
        while (stream_reader.segment_left == 0) {
            try stream_reader.finishSegment();
            if (!try stream_reader.startSegment()) return false;
        }
        try stream_reader.renewWindows();
        stream_reader.countRetained();

        const records = try stream_reader.fillWindows(@min(stream_reader.limits.max_rows, stream_reader.segment_left));
        for (stream_reader.leaves) |*leaf| {
            leaf.batch_at = leaf.at;
            leaf.startAt(leaf.at.after(leaf.fits));
        }
        stream_reader.batch_range = stream_reader.takeRange(records);
        stream_reader.segment_left -= records;
        stream_reader.batch.rows = records;
        return true;
    }

    pub fn nextArray(stream_reader: *RecordBatchReader) Error!?arrow.Array {
        errdefer stream_reader.failed = true;
        if (!try stream_reader.advance()) return null;
        const rows = stream_reader.batch.rows;
        const plan = try stream_reader.ensurePlan();
        if (plan.columns.len != stream_reader.leaves.len) return error.InvalidMetadata;
        for (stream_reader.leaves, plan.columns) |*leaf, *column| column.* = .{ .batch = &leaf.pages.batch, .from = leaf.batch_at, .to = leaf.at };
        if (stream_reader.pool == null) stream_reader.pool = try Pool.create(stream_reader.allocator, plan.adopt_leaves.len);
        const pool = stream_reader.pool.?;
        const taken = stream_reader.taken;
        errdefer for (taken) |*window| pool.giveBatch(window);
        var i = taken.len;
        while (i > 0) {
            i -= 1;
            const index = plan.adopt_leaves[i];
            try stream_reader.takeRecords(index, rows, &taken[i]);
            plan.columns[index] = .{ .batch = &taken[i], .to = .endOf(&taken[i]) };
        }
        stream_reader.countRetained();
        const array = try assemble(stream_reader.allocator, plan, rows, pool, taken);
        for (taken, plan.adopt_leaves) |*rest, index| {
            const window = &stream_reader.leaves[index].pages.batch;
            inline for (.{ "def_levels", "rep_levels" }) |name| {
                const levels = &@field(rest, name);
                moveInto(stream_reader.allocator, &@field(window, name), levels, levels.capacity) catch unreachable;
            }
            rest.deinit(stream_reader.allocator);
            rest.* = .{};
        }
        return array;
    }

    fn takeRecords(stream_reader: *RecordBatchReader, index: usize, rows: usize, out: *ColumnChunk) Error!void {
        const leaf = &stream_reader.leaves[index];
        const window = &leaf.pages.batch;
        if (leaf.batch_at.entry == 0 and window.len - leaf.at.entry <= leaf.at.entry) {
            out.* = try stream_reader.detachWindow(leaf);
        } else {
            out.* = stream_reader.pool.?.takeBatch() orelse .{};
            try copyRange(stream_reader.allocator, out, window, leaf.batch_at, leaf.at, &stream_reader.remap);
        }
        out.row_count = rows;
    }

    fn detachWindow(stream_reader: *RecordBatchReader, leaf: *Leaf) Error!ColumnChunk {
        var old = leaf.pages.batch;
        var fresh: ColumnChunk = .{};
        errdefer fresh.deinit(stream_reader.allocator);
        try copyRange(stream_reader.allocator, &fresh, &old, leaf.at, .endOf(&old), &stream_reader.remap);
        maskPadding(&old, leaf.at.slot);
        old.len = leaf.at.entry;
        old.value_count = leaf.at.slot;
        leaf.pages.batch = fresh;
        leaf.taken = .of(&old);
        startWindow(leaf);
        return old;
    }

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

    pub fn nextArrow(stream_reader: *RecordBatchReader) Error!?arrow.Export {
        var array = (try stream_reader.nextArray()) orelse return null;
        errdefer arrow.release(&array);
        return .{ .array = array, .schema = try stream_reader.arrowSchema() };
    }

    pub fn arrowSchema(stream_reader: *RecordBatchReader) Error!arrow.Schema {
        if (stream_reader.failed) return error.CursorFailed;
        return (try stream_reader.ensurePlan()).exportSchema(stream_reader.allocator);
    }

    fn ensurePlan(stream_reader: *RecordBatchReader) AssembleError!*Plan {
        if (stream_reader.plan == null) {
            const meta = &stream_reader.reader.metadata;
            var plan = try Plan.init(stream_reader.allocator, meta.schema, meta.columns.len, stream_reader.choice);
            errdefer plan.deinit();
            stream_reader.taken = try stream_reader.arena.allocator().alloc(ColumnChunk, plan.adopt_leaves.len);
            @memset(stream_reader.taken, .{});
            stream_reader.plan = plan;
        }
        return &stream_reader.plan.?;
    }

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
            leaf.range = 0;
            leaf.row = if (reads_on) at.?.row else 0;
            leaf.started = false;
            leaf.keeps = false;
            if (reads_on) {
                leaf.pages.extend(end);
                continue;
            }
            try leaf.pages.open(group, leaf.column);
            leaf.startAt(.{});
        }
        stream_reader.countRetained();
        stream_reader.segment_whole = whole;
        if (!whole) for (stream_reader.leaves, 0..) |*leaf, index| {
            if (reads_on) {
                try sift(leaf, segment, leaf.at);
            } else if (try stream_reader.locationsOf(leaf, group)) |locations| {
                leaf.row = first - try stream_reader.decodeLeaf(index, PageReader.seek, .{ locations, rows, first, end });
            }
        };
        var count: u64 = 0;
        for (segment) |range| count += range.end - range.start;
        stream_reader.segment_left = std.math.cast(usize, count) orelse return error.InvalidMetadata;
        stream_reader.segment_range = 0;
        stream_reader.segment_row = first;
    }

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

    fn finishSegment(stream_reader: *RecordBatchReader) Error!void {
        if (stream_reader.segment.len > 0 and stream_reader.segment_whole) for (stream_reader.leaves) |*leaf| {
            if (leaf.pages.pending() != 0 or leaf.at.entry != leaf.pages.batch.len) return error.InvalidMetadata;
        };
        stream_reader.leaveSegment();
    }

    fn leaveSegment(stream_reader: *RecordBatchReader) void {
        if (stream_reader.segment.len == 0) return;
        stream_reader.at = .{ .group = stream_reader.range_group, .row = stream_reader.segment[stream_reader.segment.len - 1].end };
        stream_reader.segment = &.{};
    }

    fn rowsOf(stream_reader: *const RecordBatchReader, group: usize) Error!u64 {
        const rows = stream_reader.reader.metadata.row_groups[group].num_rows;
        return std.math.cast(u64, rows) orelse error.InvalidMetadata;
    }

    fn findRanges(stream_reader: *RecordBatchReader, group: usize) Error!void {
        const allocator = stream_reader.allocator;
        const ranges = &stream_reader.ranges;
        ranges.clearRetainingCapacity();
        stream_reader.range_pos = 0;
        const rows = try stream_reader.rowsOf(group);
        if (rows == 0) {
            stream_reader.group_pos += 1;
            for (stream_reader.leaves) |*leaf| try leaf.pages.open(group, leaf.column);
            return;
        }
        for (stream_reader.selection.items[stream_reader.group_pos..]) |selected| {
            if (selected.group != group) break;
            const end = @min(selected.end, rows);
            if (selected.start < end) {
                if (ranges.getLastOrNull()) |last| if (selected.start < last.end) break;
                try ranges.append(allocator, .{ .start = selected.start, .end = end });
            }
            stream_reader.group_pos += 1;
        }
        for (stream_reader.filter, stream_reader.filter_columns) |term, column| {
            if (ranges.items.len == 0) return;
            var spans = try stream_reader.termSpans(group, term, column, rows);
            defer spans.deinit(allocator);
            const both = try intersect(allocator, ranges.items, spans.items);
            ranges.deinit(allocator);
            ranges.* = both;
        }
    }

    fn termSpans(stream_reader: *RecordBatchReader, group: usize, term: Term, column: usize, rows: u64) Error!std.ArrayList(Interval) {
        const allocator = stream_reader.allocator;
        const reader = stream_reader.reader;
        const meta = &reader.metadata;
        const chunk = meta.row_groups[group].columns[column];
        const leaf = meta.columns[column];
        const kind = columnOf(leaf, meta.schema[leaf.node]);
        const order = statsOrder(meta.column_orders, column, leaf.physical_type);
        var spans: std.ArrayList(Interval) = .empty;
        errdefer spans.deinit(allocator);
        if (!mayMatch(term.op, kind, boundsOf(chunk.statistics, rows, order))) return spans;
        try spans.append(allocator, .{ .start = 0, .end = rows });
        const index_location = chunk.column_index orelse return spans;
        const offset_location = chunk.offset_index orelse return spans;
        var arena = std.heap.ArenaAllocator.init(allocator);
        defer arena.deinit();
        const index = try parseIndex(reader, arena.allocator(), &stream_reader.index_bytes, index_location, metadata.parseColumnIndex);
        const locations = try parseIndex(reader, arena.allocator(), &stream_reader.offset_bytes, offset_location, metadata.parseOffsetIndex);
        if (locations.len == 0 or locations.len != index.null_pages.len) return spans;
        spans.clearRetainingCapacity();
        try pageRanges(allocator, &spans, term.op, kind, rows, locations, index, order);
        return spans;
    }

    fn locationsOf(stream_reader: *RecordBatchReader, leaf: *Leaf, group: usize) Error!?[]const metadata.PageLocation {
        const chunk = stream_reader.reader.metadata.row_groups[group].columns[leaf.column];
        const location = chunk.offset_index orelse return null;
        if (leaf.locations_group != group) {
            stream_reader.allocator.free(leaf.locations);
            leaf.locations = &.{};
            leaf.locations_group = null;
            const items = try parseIndex(stream_reader.reader, stream_reader.allocator, &stream_reader.offset_bytes, location, metadata.parseOffsetIndex);
            errdefer stream_reader.allocator.free(items);
            const span = try stream_reader.reader.chunkSpan(group, leaf.column);
            try checkLocations(items, span.start, span.declared, try stream_reader.rowsOf(group));
            leaf.locations = items;
            leaf.locations_group = group;
            stream_reader.countRetained();
        }
        return leaf.locations;
    }

    fn fillWindows(stream_reader: *RecordBatchReader, limit: usize) Error!usize {
        const budget = stream_reader.limits.max_output_bytes;
        var fit: Fit = .{ .records = 0, .cost = stream_reader.base_cost };
        while (true) {
            const complete = try completeAll(stream_reader.leaves, limit);
            try stream_reader.extendFit(&fit, complete);
            if (fit.records < complete) return if (fit.records == 0) error.OutputTooLarge else fit.records;
            if (complete == limit) return complete;
            const room = if (complete == 0) 0 else (budget - fit.cost) / @max(1, fit.cost / complete);
            const step = if (complete == 0) first_step else @min(max_step, @max(1, room));
            var filled = false;
            for (stream_reader.leaves, 0..) |*leaf, index| {
                if (leaf.pages.pending() == 0 or completeRecords(leaf, limit) != complete) continue;
                try stream_reader.fillLeaf(index, @min(limit - complete, step));
                filled = true;
            }
            if (!filled) return if (complete == 0) error.InvalidMetadata else complete;
        }
    }

    fn extendFit(stream_reader: *RecordBatchReader, fit: *Fit, complete: usize) Error!void {
        var most = complete;
        while (fit.records < most) {
            const records = if (most == complete) most else most - (most - fit.records) / 2;
            var cost = stream_reader.base_cost;
            for (stream_reader.leaves) |*leaf| {
                leaf.tried = leaf.fits.after(try nextRecords(leaf, records - fit.records));
                cost += try costOf(leaf, leaf.tried);
            }
            if (cost > stream_reader.limits.max_output_bytes) {
                most = records - 1;
                continue;
            }
            for (stream_reader.leaves) |*leaf| leaf.fits = leaf.tried;
            fit.* = .{ .records = records, .cost = cost };
        }
    }

    fn fillLeaf(stream_reader: *RecordBatchReader, index: usize, want: usize) Error!void {
        const leaf = &stream_reader.leaves[index];
        if (leaf.at.entry > 0) {
            const held = leaf.heldBytes() + stream_reader.remapBytes();
            try compact(stream_reader.allocator, leaf, &stream_reader.remap);
            stream_reader.retained = stream_reader.retained - held + leaf.heldBytes() + stream_reader.remapBytes();
        }
        if (stream_reader.segment_whole) {
            _ = try stream_reader.decodeLeaf(index, PageReader.fill, .{want});
            return;
        }
        const window = &leaf.pages.batch;
        const enough = window.len + want;
        while (window.len < enough) {
            const from: Place = .endOf(window);
            const step = stepOver(leaf, stream_reader.segment, enough - window.len);
            if (try stream_reader.decodeLeaf(index, PageReader.fill, .{step}) == 0) return;
            try sift(leaf, stream_reader.segment, from);
        }
    }

    fn decodeLeaf(stream_reader: *RecordBatchReader, index: usize, comptime call: anytype, args: anytype) Error!u64 {
        const pages = &stream_reader.leaves[index].pages;
        const limits = &stream_reader.limits;
        const shared = &stream_reader.shared;
        const held = pages.heldBytes() + shared.heldBytes();
        if (stream_reader.pool) |pool| pool.trimTo(limits.max_decode_bytes -| (stream_reader.retained +| limits.max_output_bytes));
        const others = stream_reader.retained - held + if (stream_reader.pool) |pool| pool.heldBytes() else 0;
        if (others > limits.max_decode_bytes) return error.DecodeTooLarge;
        defer stream_reader.retained = stream_reader.retained - held + pages.heldBytes() + shared.heldBytes();
        return try @call(.auto, call, .{ pages, decode.Limits{
            .max_stored_page_bytes = limits.max_stored_page_bytes,
            .max_header_bytes = limits.max_header_bytes,
            .max_decode_bytes = limits.max_decode_bytes - others,
            .shared = shared,
        } } ++ args);
    }

    fn remapBytes(stream_reader: *const RecordBatchReader) usize {
        return stream_reader.remap.capacity * @sizeOf(u32);
    }

    fn countRetained(stream_reader: *RecordBatchReader) void {
        var total = stream_reader.remapBytes() + stream_reader.shared.heldBytes() + stream_reader.index_bytes.capacity + stream_reader.offset_bytes.capacity + stream_reader.ranges.capacity * @sizeOf(Interval);
        for (stream_reader.leaves) |*leaf| total += leaf.heldBytes();
        stream_reader.retained = total;
        if (stream_reader.pool) |pool| pool.byte_limit = stream_reader.limits.max_decode_bytes -| total;
    }
};

const Fit = struct { records: usize, cost: usize };

const group_bytes = 1 << 30;

pub fn readRowGroup(allocator: std.mem.Allocator, reader: *reader_mod.Reader, group: usize) Error!arrow.Export {
    return readGroup(allocator, reader, group, null, group_bytes);
}

pub fn readRowGroupFields(allocator: std.mem.Allocator, reader: *reader_mod.Reader, group: usize, fields: []const usize) Error!arrow.Export {
    for (fields, 0..) |field, i| if (contains(fields[0..i], field)) return error.InvalidOptions;
    return readGroup(allocator, reader, group, fields, group_bytes);
}

fn readGroup(allocator: std.mem.Allocator, reader: *reader_mod.Reader, group: usize, fields: ?[]const usize, budget: usize) Error!arrow.Export {
    if (group >= reader.metadata.row_groups.len) return error.RowGroupOutOfRange;
    const rows = std.math.cast(usize, reader.metadata.row_groups[group].num_rows) orelse return error.OffsetOverflow;
    if (rows == 0 or (fields != null and fields.?.len == 0)) return readEmptyGroup(allocator, reader, group, fields);
    var records = try RecordBatchReader.init(allocator, reader, .{
        .fields = fields orelse &.{},
        .row_groups = &.{group},
        .max_rows = rows,
        .max_output_bytes = budget,
        .max_stored_page_bytes = budget,
        .max_decode_bytes = 2 * budget,
    });
    defer records.deinit();
    var result = (try records.nextArrow()) orelse return error.InvalidMetadata;
    errdefer result.deinit();
    if (std.math.cast(usize, result.array.length) != rows) return error.OutputTooLarge;
    if (try records.next()) |_| return error.InvalidMetadata;
    return result;
}

fn readEmptyGroup(allocator: std.mem.Allocator, reader: *reader_mod.Reader, group: usize, selection: ?[]const usize) Error!arrow.Export {
    var plan = try Plan.init(allocator, reader.metadata.schema, reader.metadata.columns.len, .{ .fields = selection });
    defer plan.deinit();
    const batches = try allocator.alloc(ColumnChunk, plan.leaves.len);
    @memset(batches, .{});
    defer {
        for (batches) |*batch| batch.deinit(allocator);
        allocator.free(batches);
    }
    for (plan.leaves, batches, plan.columns) |leaf, *batch, *column| {
        batch.* = try reader.readColumn(allocator, group, leaf.column, .{});
        column.* = .{ .batch = batch, .to = .endOf(batch) };
    }
    const rows = std.math.cast(usize, reader.metadata.row_groups[group].num_rows) orelse return error.OffsetOverflow;
    var array = try assemble(allocator, &plan, rows, null, &.{});
    errdefer arrow.release(&array);
    return .{ .array = array, .schema = try plan.exportSchema(allocator) };
}

// --- Selection ---

fn contains(list: []const usize, value: usize) bool {
    return std.mem.indexOfScalar(usize, list, value) != null;
}

const LeafSpan = struct { first: usize, end: usize };

fn fieldSpans(allocator: std.mem.Allocator, schema: []const metadata.SchemaNode) Error![]LeafSpan {
    if (schema.len == 0) return error.InvalidSchema;
    const spans = try allocator.alloc(LeafSpan, schema[0].num_children);
    var node: usize = 1;
    var leaf: usize = 0;
    for (spans) |*span| {
        span.first = leaf;
        var open: usize = 1;
        while (open > 0) : (node += 1) {
            if (node >= schema.len) return error.InvalidMetadata;
            open = open - 1 + schema[node].num_children;
            leaf += @intFromBool(!schema[node].isGroup());
        }
        span.end = leaf;
    }
    return spans;
}

fn markColumns(allocator: std.mem.Allocator, columns: []const usize, count: usize) Error![]bool {
    const marked = try allocator.alloc(bool, count);
    @memset(marked, false);
    for (columns) |column| {
        if (column >= count) return error.ColumnOutOfRange;
        if (marked[column]) return error.InvalidOptions;
        marked[column] = true;
    }
    return marked;
}

fn selectFields(allocator: std.mem.Allocator, spans: []const LeafSpan, options: RecordBatchReaderOptions) Error![]usize {
    var fields: std.ArrayList(usize) = .empty;
    if (options.columns.len > 0) {
        for (options.columns) |column| {
            const field = for (spans, 0..) |span, i| {
                if (column < span.end) break i;
            } else return error.InvalidMetadata;
            if (!contains(fields.items, field)) try fields.append(allocator, field);
        }
    } else if (options.fields.len > 0) {
        for (options.fields, 0..) |field, i| {
            if (contains(options.fields[0..i], field)) return error.InvalidOptions;
            if (field >= spans.len) return error.ColumnOutOfRange;
        }
        try fields.appendSlice(allocator, options.fields);
    } else for (0..spans.len) |field| try fields.append(allocator, field);
    return fields.items;
}

fn checkByteArrays(reader: *const reader_mod.Reader, spans: []const LeafSpan, selected: []const usize, given: []const usize, refusal: Error) Error!void {
    for (given, 0..) |field, i| {
        if (field >= spans.len) return error.ColumnOutOfRange;
        if (contains(given[0..i], field) or !contains(selected, field)) return error.InvalidOptions;
        const span = spans[field];
        if (span.end - span.first != 1) return refusal;
        const column = reader.metadata.columns[span.first];
        if (column.physical_type != .byte_array or column.max_repetition_level != 0) return refusal;
    }
}

fn selectRanges(allocator: std.mem.Allocator, reader: *const reader_mod.Reader, options: RecordBatchReaderOptions) Error!std.ArrayList(RowRange) {
    var selection: std.ArrayList(RowRange) = .empty;
    errdefer selection.deinit(allocator);
    const group_count = reader.metadata.row_groups.len;
    if (options.rows) |rows| {
        try checkRows(reader, rows);
        try selection.appendSlice(allocator, rows);
    } else for (0..if (options.row_groups) |groups| groups.len else group_count) |i| {
        const group = if (options.row_groups) |groups| groups[i] else i;
        if (group >= group_count) return error.RowGroupOutOfRange;
        try selection.append(allocator, .{ .group = group, .start = 0, .end = std.math.maxInt(u64) });
    }
    return selection;
}

fn checkRows(reader: *const reader_mod.Reader, ranges: []const RowRange) Error!void {
    for (ranges) |range| {
        if (range.group >= reader.metadata.row_groups.len) return error.RowGroupOutOfRange;
        const rows = std.math.cast(u64, reader.metadata.row_groups[range.group].num_rows) orelse return error.InvalidMetadata;
        if (range.start > range.end or range.end > rows) return error.RowOutOfRange;
    }
}

fn checkFilter(allocator: std.mem.Allocator, reader: *const reader_mod.Reader, spans: []const LeafSpan, terms: []const Term) Error![]usize {
    const columns = try allocator.alloc(usize, terms.len);
    for (terms, columns) |term, *column| {
        if ((term.field == null) == (term.column == null)) return error.InvalidPredicate;
        if (term.field) |field| {
            if (field >= spans.len) return error.ColumnOutOfRange;
            const span = spans[field];
            if (span.end - span.first != 1 or reader.metadata.columns[span.first].path.len != 1) return error.UnsupportedPredicate;
            column.* = span.first;
        } else column.* = term.column.?;
        if (column.* >= reader.metadata.columns.len) return error.ColumnOutOfRange;
        const leaf = reader.metadata.columns[column.*];
        if (leaf.max_repetition_level != 0) return error.UnsupportedPredicate;
        try check(term, columnOf(leaf, reader.metadata.schema[leaf.node]));
    }
    return columns;
}

fn parseIndex(reader: *const reader_mod.Reader, allocator: std.mem.Allocator, buffer: *std.ArrayList(u8), location: metadata.IndexLocation, comptime parse: anytype) Error!@typeInfo(@typeInfo(@TypeOf(parse)).@"fn".return_type.?).error_union.payload {
    const bytes = try reader.indexBytes(buffer, location);
    var budget: memory.Budget = .{ .used = 0, .limit = reader.options.max_index_bytes };
    var charged: memory.BudgetAllocator = .{ .backing = allocator, .budget = &budget };
    return parse(charged.allocator(), bytes) catch |err| if (err == error.OutOfMemory and budget.denied) error.IndexTooLarge else err;
}

fn checkLocations(locations: []const metadata.PageLocation, start: u64, declared: u64, rows: u64) Error!void {
    const low: i64 = std.math.cast(i64, start) orelse return error.InvalidMetadata;
    const high: i64 = std.math.cast(i64, declared) orelse return error.InvalidMetadata;
    const last_row: i64 = std.math.cast(i64, rows) orelse return error.InvalidMetadata;
    for (locations) |location| {
        if (location.offset < low or location.offset >= high or location.first_row > last_row) return error.InvalidMetadata;
    }
}

// --- Windows ---

fn completeAll(leaves: []Leaf, limit: usize) Error!usize {
    var complete = limit;
    for (leaves) |*leaf| {
        const batch = &leaf.pages.batch;
        if (batch.max_repetition_level != 0 and leaf.at.entry < batch.len and batch.rep_levels.items[leaf.at.entry] != 0) return error.CorruptPage;
        complete = @min(complete, completeRecords(leaf, complete));
    }
    return complete;
}

fn completeRecords(leaf: *Leaf, limit: usize) usize {
    const batch = &leaf.pages.batch;
    if (batch.max_repetition_level == 0) return @min(limit, batch.len - leaf.at.entry);
    var index = leaf.at.entry + leaf.scanned;
    while (index + bits.level_block <= batch.len) : (index += bits.level_block) {
        const starts = bits.countZeroLevels(batch.rep_levels.items[index..][0..bits.level_block]);
        if (leaf.starts + starts > limit) break;
        leaf.starts += starts;
    }
    while (index < batch.len and leaf.starts <= limit) : (index += 1) {
        leaf.starts += @intFromBool(batch.rep_levels.items[index] == 0);
    }
    leaf.scanned = index - leaf.at.entry;
    if (leaf.pages.pending() != 0) return @min(limit, leaf.starts -| 1);
    return @min(limit, leaf.starts);
}

fn nextRecords(leaf: *const Leaf, records: usize) Error!Place {
    const batch = &leaf.pages.batch;
    if (batch.max_repetition_level == 0) return .{ .entry = records, .slot = records };
    const from = leaf.at.entry + leaf.fits.entry;
    if (from >= batch.len) return error.InvalidMetadata;
    const entries = 1 + bits.indexOfZeroLevel(batch.rep_levels.items[from + 1 .. batch.len], records);
    return .{ .entry = entries, .slot = bits.countAtLeast(batch.def_levels.items[from..][0..entries], batch.element_definition_level) };
}

const view_extra_cost = arrow.view_bytes - 4;

fn costOf(leaf: *const Leaf, count: Place) Error!usize {
    const batch = &leaf.pages.batch;
    const levels = 4 * count.entry;
    if (batch.physical_type != .byte_array) return levels + (try fixedWidth(batch) + 1) * count.slot;
    if (count.slot == 0) return levels;
    const offsets = batch.offsets.items;
    if (offsets.len < leaf.at.slot + count.slot + 1) return error.InvalidMetadata;
    const per_slot: usize = if (leaf.view) 5 + view_extra_cost else 5;
    return levels + per_slot * count.slot + offsets[leaf.at.slot + count.slot] - offsets[leaf.at.slot];
}

fn fixedWidth(batch: *const ColumnChunk) Error!usize {
    return batch.physical_type.fixedWidth(batch.type_length) orelse switch (batch.physical_type) {
        .boolean => 1,
        else => error.UnsupportedPhysicalType,
    };
}

fn clearTaken(leaf: *Leaf) void {
    const window = &leaf.pages.batch;
    if (leaf.at.entry == 0 or leaf.at.entry < window.len) return;
    window.clear();
    startWindow(leaf);
}

fn startWindow(leaf: *Leaf) void {
    if (leaf.pages.batch.dictionary) leaf.pages.scratch.renumberDictionary();
    leaf.at = .{};
}

fn compact(allocator: std.mem.Allocator, leaf: *Leaf, remap: *std.ArrayList(u32)) Error!void {
    clearTaken(leaf);
    if (leaf.at.entry == 0) return;
    const window = &leaf.pages.batch;
    if (window.dictionary) {
        var rest: ColumnChunk = .{};
        errdefer rest.deinit(allocator);
        try copyRange(allocator, &rest, window, leaf.at, .endOf(window), remap);
        window.deinit(allocator);
        window.* = rest;
    } else try shiftWindow(window, leaf.at);
    startWindow(leaf);
}

fn moveInto(allocator: std.mem.Allocator, list: anytype, storage: @TypeOf(list), capacity: usize) error{OutOfMemory}!void {
    if (list.capacity >= capacity) return;
    storage.clearRetainingCapacity();
    try storage.ensureTotalCapacityPrecise(allocator, @max(storage.capacity, capacity));
    storage.appendSliceAssumeCapacity(list.items);
    std.mem.swap(@TypeOf(list.*), list, storage);
}

fn maskPadding(batch: *ColumnChunk, slots: usize) void {
    const rest = slots % 8;
    if (rest == 0) return;
    const mask: u8 = (@as(u8, 1) << @intCast(rest)) - 1;
    const last = slots / 8;
    if (batch.null_slots != 0 and last < batch.validity_bits.items.len) batch.validity_bits.items[last] &= mask;
    if (batch.physical_type == .boolean and last < batch.value_bytes.items.len) batch.value_bytes.items[last] &= mask;
}

fn stepOver(leaf: *Leaf, segment: []const Interval, want: usize) usize {
    while (leaf.range < segment.len and segment[leaf.range].end <= leaf.row) leaf.range += 1;
    if (leaf.range == segment.len) return @min(want, first_step);
    const next = @max(segment[leaf.range].start, leaf.row);
    if (!leaf.pages.reaches(next)) {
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

fn sift(leaf: *Leaf, segment: []const Interval, from: Place) Error!void {
    const window = &leaf.pages.batch;
    const nested = window.max_repetition_level != 0;
    const end: Place = .endOf(window);
    var read = from;
    var write = from;
    const nulls = if (window.null_slots == 0) 0 else end.slot - from.slot - bits.count(window.validity_bits.items, from.slot, end.slot - from.slot);
    var starts: RowStarts = undefined;
    if (nested) {
        starts = .init(window, from.entry);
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
    if (window.null_slots != 0) window.null_slots -= nulls - (write.slot - from.slot - bits.count(window.validity_bits.items, from.slot, write.slot - from.slot));
}

const RowStarts = struct {
    repetitions: []const u16,
    definitions: []const u16,
    element_definition: u16,
    entry: usize,
    block: usize,
    block_end: usize,
    starts: u64 = 0,
    slots: u64 = 0,

    const Step = struct {
        count: Place,
        starts: usize,
        found: bool,
    };

    fn init(window: *const ColumnChunk, entry: usize) RowStarts {
        return .{ .repetitions = window.rep_levels.items, .definitions = window.def_levels.items, .element_definition = window.element_definition_level, .entry = entry, .block = entry, .block_end = entry };
    }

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

fn shiftWindow(window: *ColumnChunk, at: Place) Error!void {
    const left: Place = .{ .entry = window.len - at.entry, .slot = window.value_count - at.slot };
    try endWindow(window, try moveEntries(window, at, .{}, left));
    if (window.null_slots != 0) window.null_slots = left.slot - bits.count(window.validity_bits.items, 0, left.slot);
}

fn rowCountOf(batch: *const ColumnChunk) usize {
    return if (batch.max_repetition_level == 0) batch.len else bits.countZeroLevels(batch.rep_levels.items);
}

fn copyRange(allocator: std.mem.Allocator, out: *ColumnChunk, src: *const ColumnChunk, from: Place, to: Place, remap: *std.ArrayList(u32)) Error!void {
    const entries = to.entry - from.entry;
    const slots = to.slot - from.slot;
    std.debug.assert(out.len == 0);
    out.physical_type = src.physical_type;
    out.type_length = src.type_length;
    out.max_definition_level = src.max_definition_level;
    out.max_repetition_level = src.max_repetition_level;
    out.element_definition_level = src.element_definition_level;
    out.layout = .spaced;
    out.dictionary = src.dictionary;
    if (entries == 0) return;
    if (src.max_definition_level > 0) {
        try copyBits(allocator, &out.validity_bits, src.validity_bits.items, from.slot, slots);
        if (src.null_slots > 0) out.null_slots = slots - bits.count(out.validity_bits.items, 0, slots);
    }
    switch (src.physical_type) {
        .byte_array => if (src.dictionary) {
            try copyDictionary(allocator, out, src, from.slot, to.slot, remap);
        } else {
            const offsets = src.offsets.items[from.slot .. to.slot + 1];
            try out.offsets.resize(allocator, offsets.len);
            for (out.offsets.items, offsets) |*offset, source| offset.* = source - offsets[0];
            try out.bytes.appendSlice(allocator, src.bytes.items[offsets[0]..offsets[slots]]);
        },
        .boolean => try copyBits(allocator, &out.value_bytes, src.value_bytes.items, from.slot, slots),
        else => {
            const width = try fixedWidth(src);
            try out.value_bytes.appendSlice(allocator, src.value_bytes.items[from.slot * width .. to.slot * width]);
        },
    }
    if (src.definitionLevels()) |levels| try out.def_levels.appendSlice(allocator, levels[from.entry..to.entry]);
    if (src.repetitionLevels()) |levels| try out.rep_levels.appendSlice(allocator, levels[from.entry..to.entry]);
    out.null_entries = if (out.definitionLevels()) |levels| entries - bits.countAtLeast(levels, out.max_definition_level) else out.null_slots;
    out.len = entries;
    out.value_count = slots;
    out.row_count = rowCountOf(out);
}

fn copyBits(allocator: std.mem.Allocator, out: anytype, source: []const u8, from: usize, len: usize) error{OutOfMemory}!void {
    try out.resize(allocator, (len + 7) / 8);
    bits.fillBytes(out.items, 0);
    bits.copy(out.items, 0, source, from, len);
}

fn copyDictionary(allocator: std.mem.Allocator, out: *ColumnChunk, src: *const ColumnChunk, from: usize, to: usize, remap: *std.ArrayList(u32)) Error!void {
    const unmapped = std.math.maxInt(u32);
    try remap.resize(allocator, src.dict_offsets.items.len -| 1);
    @memset(remap.items, unmapped);
    try out.dict_offsets.append(allocator, 0);
    try out.offsets.ensureTotalCapacity(allocator, to - from + 1);
    try out.value_bytes.ensureTotalCapacity(allocator, (to - from) * @sizeOf(u32));
    const charges = src.offsets.items[from .. to + 1];
    out.offsets.appendAssumeCapacity(0);
    for (src.dictionaryIndices()[from..to], charges[1..], from..) |old, charge, slot| {
        var index: u32 = 0;
        if (src.null_slots == 0 or bits.get(src.validity_bits.items, slot)) {
            if (remap.items[old] == unmapped) {
                try out.bytes.appendSlice(allocator, src.dictionaryEntry(old));
                remap.items[old] = @intCast(out.dict_offsets.items.len - 1);
                try out.dict_offsets.append(allocator, @intCast(out.bytes.items.len));
            }
            index = remap.items[old];
        }
        out.value_bytes.appendSliceAssumeCapacity(std.mem.asBytes(&index));
        out.offsets.appendAssumeCapacity(charge - charges[0]);
    }
}

// --- Arrays of records ---

const AssembleError = reader_mod.ReadError || arrow.Error || error{ InvalidSchema, UnsupportedLogicalType, TimestampOutOfRange, DecimalOutOfRange, DictionaryUnsupported, ViewUnsupported };

const LeafWindow = struct {
    batch: *const ColumnChunk,
    from: Place = .{},
    to: Place,

    fn bytes(window: LeafWindow) AssembleError![]const u8 {
        const offsets = window.batch.offsets.items;
        if (window.from.slot == window.to.slot) return &.{};
        if (offsets.len < window.to.slot + 1) return error.InvalidMetadata;
        const start = offsets[window.from.slot];
        const end = offsets[window.to.slot];
        if (end < start or window.batch.bytes.items.len < end) return error.InvalidMetadata;
        if (end - start > std.math.maxInt(i32)) return error.OffsetOverflow;
        return window.batch.bytes.items[start..end];
    }
};

const Kind = enum { primitive, structure, list, map };

const Value = enum { boolean, binary, utf8, fixed, decimal, int96, int8, uint8, int16, uint16, unknown };

const Node = struct {
    name: []const u8,
    format: []const u8,
    nullable: bool,
    definition: u16,
    repetition: u16,
    column: usize = 0,
    first_leaf: usize,
    leaf_end: usize,
    kind: Kind,
    children: []*Node = &.{},
    physical: metadata.PhysicalType = .boolean,
    value: Value = .boolean,
    width: usize = 0,
    adoptable: bool = false,
    dictionary: bool = false,
    view: bool = false,
    wide: bool = false,
    out: Output = .{},

    fn hasOffsets(node: *const Node) bool {
        return switch (node.kind) {
            .structure => false,
            .list, .map => true,
            .primitive => (node.value == .binary or node.value == .utf8) and !node.dictionary,
        };
    }

    fn bufferCount(node: *const Node) usize {
        return switch (node.kind) {
            .structure => 1,
            .list, .map => 2,
            .primitive => if (node.value == .unknown) 0 else if (node.view) 4 else if (node.hasOffsets()) 3 else 2,
        };
    }
};

const Output = struct {
    rows: usize = 0,
    nulls: usize = 0,
    validity: []const u8 = &.{},
    offsets: []const i32 = &.{},
    values: []const u8 = &.{},
    dictionary_offsets: []const i32 = &.{},
    dictionary_values: []const u8 = &.{},
    room: Room = .{},
};

const Room = struct {
    validity: []u8 = &.{},
    offsets: []i32 = &.{},
    values: []u8 = &.{},
    views: []u8 = &.{},
    sizes: []i64 = &.{},
    wide_offsets: []i64 = &.{},
    arrays: []arrow.Array = &.{},
    buffers: []?*const anyopaque = &.{},
    dictionary_buffers: []?*const anyopaque = &.{},
    children: []*arrow.Array = &.{},
};

const no_values: [1]u8 align(64) = .{0};

const Choice = struct {
    fields: ?[]const usize = null,
    columns: ?[]const bool = null,
    dictionary: []const usize = &.{},
    views: []const usize = &.{},
    large_offsets: bool = false,
};

const Plan = struct {
    arena: std.heap.ArenaAllocator,
    root: *Node,
    leaves: []*const Node,
    adopt_leaves: []const usize,
    columns: []LeafWindow,
    adopting: bool = false,

    pub fn init(allocator: std.mem.Allocator, schema: []const metadata.SchemaNode, column_count: usize, choice: Choice) AssembleError!Plan {
        var arena = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();
        const nodes = arena.allocator();
        var index: usize = 0;
        var leaf_count: usize = 0;
        const root = try parseNode(nodes, schema, &index, &leaf_count, 0, 0, .root);
        if (index != schema.len or leaf_count != column_count) return error.InvalidSchema;
        if (choice.fields) |listed| {
            const children = try nodes.alloc(*Node, listed.len);
            leaf_count = 0;
            for (listed, children, 0..) |field, *child, i| {
                if (field >= root.children.len) return error.ColumnOutOfRange;
                if (contains(listed[0..i], field)) return error.InvalidSchema;
                child.* = root.children[field];
                if (choice.columns) |marked| try prune(child.*, marked);
                numberLeaves(child.*, &leaf_count);
            }
            root.children = children;
        }
        root.first_leaf = 0;
        root.leaf_end = leaf_count;
        for (choice.dictionary) |field| {
            const child = try flatByteArray(root, choice.fields, field) orelse return error.DictionaryUnsupported;
            child.dictionary = true;
        }
        for (choice.views) |field| {
            const child = try flatByteArray(root, choice.fields, field) orelse return error.ViewUnsupported;
            if (child.dictionary) return error.InvalidSchema;
            child.view = true;
        }
        if (choice.large_offsets) markWide(root);
        const leaves = try nodes.alloc(*const Node, leaf_count);
        var adopted: std.ArrayList(usize) = try .initCapacity(nodes, leaf_count);
        collectLeaves(root, leaves, &adopted);
        const columns = try nodes.alloc(LeafWindow, leaf_count);
        return .{ .arena = arena, .root = root, .leaves = leaves, .adopt_leaves = adopted.items, .columns = columns };
    }

    pub fn deinit(plan: *Plan) void {
        plan.arena.deinit();
        plan.* = undefined;
    }

    pub fn exportSchema(plan: *const Plan, allocator: std.mem.Allocator) AssembleError!arrow.Schema {
        const owner = try arrow.SchemaOwner.create(allocator);
        errdefer owner.destroy();
        return exportSchemaNode(owner, plan.root);
    }

    fn windowOf(plan: *const Plan, node: *const Node) LeafWindow {
        return plan.columns[node.first_leaf];
    }

    fn adopts(plan: *const Plan, node: *const Node) bool {
        return plan.adopting and node.adoptable;
    }
};

fn flatByteArray(root: *const Node, fields: ?[]const usize, field: usize) AssembleError!?*Node {
    const position = if (fields) |selected| (std.mem.indexOfScalar(usize, selected, field) orelse return error.ColumnOutOfRange) else field;
    if (position >= root.children.len) return error.ColumnOutOfRange;
    const child = root.children[position];
    return if (child.kind == .primitive and child.repetition == 0 and child.hasOffsets()) child else null;
}

fn collectLeaves(node: *Node, leaves: []*const Node, adopted: *std.ArrayList(usize)) void {
    for (node.children) |child| collectLeaves(child, leaves, adopted);
    if (node.kind != .primitive) return;
    leaves[node.first_leaf] = node;
    switch (node.value) {
        .boolean, .binary, .utf8, .fixed => {
            node.adoptable = true;
            adopted.appendAssumeCapacity(node.first_leaf);
        },
        .decimal, .int96, .int8, .uint8, .int16, .uint16, .unknown => {},
    }
}

fn markWide(node: *Node) void {
    for (node.children) |child| markWide(child);
    if (node.kind == .map or node.view or !node.hasOffsets()) return;
    node.wide = true;
    node.format = if (node.kind == .list) "+L" else if (node.value == .utf8) "U" else "Z";
}

const Block = struct {
    bytes: []align(64) u8 = &.{},
    used: usize = 0,
    arrays: usize = 0,

    fn take(block: *Block, comptime T: type, count: usize) error{OffsetOverflow}![]T {
        const size = std.math.mul(usize, count, @sizeOf(T)) catch return error.OffsetOverflow;
        const start = block.used;
        if (size > std.math.maxInt(isize) - 64 -| start) return error.OffsetOverflow;
        block.used = std.mem.alignForward(usize, start + size, 64);
        if (block.bytes.len == 0) return &.{};
        return @as([*]T, @ptrCast(@alignCast(block.bytes[start..].ptr)))[0..count];
    }

    fn takeAll(block: *Block, plan: *const Plan, rows: usize, taken: usize) AssembleError!struct { []BlockOwner, []ColumnChunk } {
        const owner = try block.take(BlockOwner, 1);
        const kept = try block.take(ColumnChunk, taken);
        try block.takeNode(plan, plan.root, rows);
        return .{ owner, kept };
    }

    fn takeNode(block: *Block, plan: *const Plan, node: *Node, rows: usize) AssembleError!void {
        const room = &node.out.room;
        node.out = .{};
        block.arrays += 1;
        room.arrays = try block.take(arrow.Array, if (node.dictionary) 2 else 1);
        room.buffers = try block.take(?*const anyopaque, node.bufferCount());
        room.children = try block.take(*arrow.Array, node.children.len);
        for (node.children) |child| try block.takeNode(plan, child, rows);
        if (node == plan.root) return;
        if (node.first_leaf == node.leaf_end) return;
        const window = plan.windowOf(node);
        const entries = window.to.entry - window.from.entry;
        if (node.wide) room.wide_offsets = try block.take(i64, entries + 1);
        if (plan.adopts(node)) {
            if (node.view) {
                room.views = try block.take(u8, std.math.mul(usize, entries, arrow.view_bytes) catch return error.OffsetOverflow);
                room.sizes = try block.take(i64, 1);
            }
            if (node.dictionary) {
                block.arrays += 1;
                room.dictionary_buffers = try block.take(?*const anyopaque, 3);
            }
            return;
        }
        room.validity = try block.take(u8, (entries + 7) / 8);
        if (node.hasOffsets()) room.offsets = try block.take(i32, entries + 1);
        if (node.kind == .primitive) room.values = try block.take(u8, switch (node.value) {
            .boolean => (entries + 7) / 8,
            .binary, .utf8 => (try window.bytes()).len,
            else => std.math.mul(usize, entries, node.width) catch return error.OffsetOverflow,
        });
    }
};

fn assemble(allocator: std.mem.Allocator, plan: *Plan, rows: usize, pool: ?*Pool, taken: []ColumnChunk) AssembleError!arrow.Array {
    plan.adopting = taken.len != 0;
    defer plan.adopting = false;
    if (plan.adopting and taken.len != plan.adopt_leaves.len) return error.InvalidMetadata;
    for (plan.columns, plan.leaves) |window, leaf| {
        const batch = window.batch;
        if (window.from.entry > window.to.entry or window.to.entry > batch.len or window.from.slot > window.to.slot or window.to.slot > batch.value_count) return error.InvalidMetadata;
        if ((leaf.dictionary or leaf.view) and !plan.adopting) return error.InvalidMetadata;
        if (leaf.value == .utf8 and !leaf.dictionary) try checkCharacters(try window.bytes(), batch.offsets.items[window.from.slot..window.to.slot]);
    }
    var counted: Block = .{};
    _ = try counted.takeAll(plan, rows, taken.len);
    const bytes = if (pool) |shared| try shared.take(counted.used) else try allocator.alignedAlloc(u8, .@"64", counted.used);
    errdefer if (pool) |shared| shared.give(bytes) else allocator.free(bytes);
    var block: Block = .{ .bytes = bytes };
    const owner, const kept = try block.takeAll(plan, rows, taken.len);
    owner[0] = .{ .allocator = allocator, .block = bytes, .references = block.arrays, .pool = pool, .kept = kept };
    plan.root.out.rows = rows;
    for (plan.root.children) |child| try fillNode(plan, child, .{}, rows);
    describe(plan.root, &owner[0]);
    for (kept, taken) |*held, *source| {
        held.* = source.*;
        held.def_levels = .empty;
        held.rep_levels = .empty;
        source.* = .{ .def_levels = source.def_levels, .rep_levels = source.rep_levels };
    }
    if (pool) |shared| shared.references += 1;
    return plan.root.out.room.arrays[0];
}

fn describe(node: *Node, owner: *BlockOwner) void {
    const out = &node.out;
    const room = &out.room;
    const buffers = room.buffers;
    const nulls = if (node.nullable) out.nulls else 0;
    if (buffers.len > 0) buffers[0] = if (nulls == 0) null else out.validity.ptr;
    if (node.view) {
        buffers[1] = room.views.ptr;
        buffers[2] = pointer(out.values);
        buffers[3] = room.sizes.ptr;
    } else if (node.hasOffsets()) {
        buffers[1] = if (node.wide) room.wide_offsets.ptr else out.offsets.ptr;
        if (buffers.len == 3) buffers[2] = pointer(out.values);
    } else if (buffers.len == 2) buffers[1] = pointer(out.values);
    for (node.children, room.children) |child, *slot| {
        describe(child, owner);
        slot.* = &child.out.room.arrays[0];
    }
    room.arrays[0] = .{
        .length = @intCast(out.rows),
        .null_count = @intCast(nulls),
        .n_buffers = @intCast(buffers.len),
        .buffers = buffers.ptr,
        .n_children = @intCast(node.children.len),
        .children = if (node.children.len == 0) null else room.children.ptr,
        .dictionary = if (node.dictionary) &room.arrays[1] else null,
        .release = arrow.releaseWith(arrow.Array, BlockOwner),
        .private_data = owner,
    };
    if (!node.dictionary) return;
    room.dictionary_buffers[0..3].* = .{ null, out.dictionary_offsets.ptr, pointer(out.dictionary_values) };
    room.arrays[1] = .{
        .length = @intCast(out.dictionary_offsets.len - 1),
        .n_buffers = 3,
        .buffers = room.dictionary_buffers.ptr,
        .release = arrow.releaseWith(arrow.Array, BlockOwner),
        .private_data = owner,
    };
}

fn pointer(bytes: []const u8) *const anyopaque {
    return if (bytes.len == 0) &no_values else bytes.ptr;
}

// --- Filling ---

const Context = struct { repetition: u16 = 0, definition: u16 = 0 };

const Entries = struct {
    batch: *const ColumnChunk,
    at: Place,
    end: usize,
    count: usize = 0,

    fn of(window: LeafWindow) Entries {
        return .{ .batch = window.batch, .at = window.from, .end = window.to.entry };
    }

    fn next(entries: *Entries) bool {
        entries.at = entries.at.after(.{ .entry = entries.count, .slot = entries.count });
        entries.count = @min(bits.level_block, entries.end - entries.at.entry);
        return entries.count > 0;
    }

    fn reaching(entries: *const Entries, definition: u16) u64 {
        const batch = entries.batch;
        if (batch.definitionLevels()) |levels| return bits.atLeast(levels[entries.at.entry..][0..entries.count], definition);
        if (definition > batch.max_definition_level) return 0;
        const all = @as(u64, std.math.maxInt(u64)) >> @intCast(64 - entries.count);
        const slot_per_entry = entries.at.slot;
        return if (definition == 0 or batch.null_slots == 0) all else all & bits.load64(batch.validity_bits.items, slot_per_entry);
    }

    fn starting(entries: *const Entries, context: Context) u64 {
        const reached = entries.reaching(context.definition);
        const levels = entries.batch.repetitionLevels() orelse return reached;
        return reached & bits.atMost(levels[entries.at.entry..][0..entries.count], context.repetition);
    }
};

fn fillNode(plan: *const Plan, node: *Node, context: Context, rows: usize) AssembleError!void {
    node.out.rows = rows;
    if (node.first_leaf == node.leaf_end) return if (rows > 0) error.InvalidMetadata;
    switch (node.kind) {
        .structure => {
            try structRows(plan, node, context, rows);
            for (node.children) |child| try fillNode(plan, child, context, rows);
        },
        .list, .map => {
            const elements = try listRows(plan, node, context, rows);
            try fillNode(plan, node.children[0], .{ .repetition = context.repetition + 1, .definition = node.definition + 1 }, elements);
        },
        .primitive => {
            const window = plan.windowOf(node);
            if (window.to.slot - window.from.slot != rows) return error.InvalidMetadata;
            if (plan.adopts(node)) try adoptLeaf(node, window, rows) else try copyLeaf(node, window, rows);
        },
    }
    for (node.out.room.wide_offsets[0..if (node.wide) rows + 1 else 0], 0..) |*wide, i| wide.* = node.out.offsets[i];
}

fn setValidity(node: *Node, row: usize, starts: u64, valid: u64, rows: usize) AssembleError!usize {
    const count = @popCount(starts);
    if (count > rows - row) return error.InvalidMetadata;
    bits.store(node.out.room.validity, row, bits.pack(valid, starts), count);
    node.out.nulls += @popCount(starts & ~valid);
    return row + count;
}

fn structRows(plan: *const Plan, node: *Node, context: Context, rows: usize) AssembleError!void {
    const out = &node.out;
    bits.fillBytes(out.room.validity, 0);
    out.validity = out.room.validity;
    var row: usize = 0;
    var entries: Entries = .of(plan.windowOf(node));
    while (entries.next()) row = try setValidity(node, row, entries.starting(context), entries.reaching(node.definition), rows);
    if (row != rows) return error.InvalidMetadata;
    if (out.nulls > 0) for (plan.columns[node.first_leaf..node.leaf_end]) |leaf| try checkNullRows(leaf, node, context, rows);
}

fn checkNullRows(window: LeafWindow, node: *const Node, context: Context, rows: usize) AssembleError!void {
    var row: usize = 0;
    var entries: Entries = .of(window);
    while (entries.next()) {
        const starts = entries.starting(context);
        const count = @popCount(starts);
        if (count > rows - row) return error.InvalidMetadata;
        const holds_value = bits.pack(entries.reaching(node.definition), starts);
        if (holds_value & ~bits.load64(node.out.validity, row) != 0) return error.InvalidMetadata;
        row += count;
    }
    if (row != rows) return error.InvalidMetadata;
}

fn listRows(plan: *const Plan, node: *Node, context: Context, rows: usize) AssembleError!usize {
    const out = &node.out;
    const offsets = out.room.offsets;
    bits.fillBytes(out.room.validity, 0);
    out.validity = out.room.validity;
    out.offsets = offsets;
    var row: usize = 0;
    var elements: usize = 0;
    var entries: Entries = .of(plan.windowOf(node));
    while (entries.next()) {
        const starts = entries.starting(context);
        const element_starts = entries.starting(.{ .repetition = context.repetition + 1, .definition = node.definition + 1 });
        const after = try setValidity(node, row, starts, entries.reaching(node.definition), rows);
        var left = starts;
        for (offsets[row..after]) |*offset| {
            const before = (left & (~left +% 1)) - 1;
            offset.* = @intCast(elements + @popCount(element_starts & before));
            left &= left - 1;
        }
        row = after;
        elements += @popCount(element_starts);
        if (elements > std.math.maxInt(i32)) return error.OffsetOverflow;
    }
    if (row != rows or (rows > 0 and offsets[0] != 0)) return error.InvalidMetadata;
    offsets[rows] = @intCast(elements);
    return elements;
}

fn adoptLeaf(node: *Node, window: LeafWindow, rows: usize) AssembleError!void {
    const batch = window.batch;
    const out = &node.out;
    if (window.from.entry != 0 or window.from.slot != 0) return error.InvalidMetadata;
    if (batch.null_slots != 0) {
        if (batch.validity_bits.items.len * 8 < rows) return error.InvalidMetadata;
        out.validity = batch.validity_bits.items;
        out.nulls = rows - bits.count(out.validity, 0, rows);
    }
    if (node.dictionary) return adoptDictionary(node, batch, rows);
    if (!node.hasOffsets()) {
        const size = if (node.value == .boolean) (rows + 7) / 8 else rows * node.width;
        if (batch.value_bytes.items.len < size) return error.InvalidMetadata;
        out.values = batch.value_bytes.items;
        return;
    }
    const offsets = batch.offsets.items;
    if (offsets.len < rows + 1 or offsets[0] != 0 or batch.bytes.items.len < offsets[rows]) return error.InvalidMetadata;
    if (offsets[rows] > std.math.maxInt(i32)) return error.OffsetOverflow;
    out.offsets = @ptrCast(offsets[0 .. rows + 1]);
    out.values = batch.bytes.items;
    if (!node.view) return;
    out.room.sizes[0] = @intCast(out.values.len);
    arrow.fillViews(out.room.views[0 .. rows * arrow.view_bytes], out.offsets, out.values);
}

fn adoptDictionary(node: *Node, batch: *const ColumnChunk, rows: usize) AssembleError!void {
    const out = &node.out;
    if (!batch.dictionary or batch.value_bytes.items.len < rows * @sizeOf(u32)) return error.InvalidMetadata;
    out.values = batch.value_bytes.items;
    const count = batch.dictionaryLen(rows);
    const offsets = if (count == 0) reader_mod.empty_dictionary_offsets[0..1] else batch.dict_offsets.items[0 .. count + 1];
    if (offsets[0] != 0 or batch.bytes.items.len < offsets[count]) return error.InvalidMetadata;
    if (offsets[count] > std.math.maxInt(i32)) return error.OffsetOverflow;
    out.dictionary_offsets = @ptrCast(offsets);
    out.dictionary_values = batch.bytes.items[0..offsets[count]];
    if (node.value == .utf8) try checkCharacters(out.dictionary_values, offsets[0..count]);
}

fn copyLeaf(node: *Node, window: LeafWindow, rows: usize) AssembleError!void {
    const batch = window.batch;
    const out = &node.out;
    const slot = window.from.slot;
    const values = out.room.values;
    if (batch.null_slots != 0) {
        bits.fillBytes(out.room.validity, 0);
        bits.copy(out.room.validity, 0, batch.validity_bits.items, slot, rows);
        out.validity = out.room.validity;
        out.nulls = rows - bits.count(out.validity, 0, rows);
    }
    out.values = values;
    switch (node.value) {
        .boolean => {
            bits.fillBytes(values, 0);
            bits.copy(values, 0, batch.value_bytes.items, slot, rows);
        },
        .binary, .utf8 => {
            const offsets = out.room.offsets[0 .. rows + 1];
            out.offsets = offsets;
            offsets[0] = 0;
            if (rows == 0) return;
            const source = batch.offsets.items[slot..][0 .. rows + 1];
            for (offsets, source) |*offset, end| offset.* = @intCast(end - source[0]);
            @memcpy(values, try window.bytes());
        },
        .unknown => {
            for (slot..slot + rows) |at| if (!batch.isNull(at)) return error.InvalidMetadata;
            out.nulls = rows;
        },
        else => {
            const width = batch.physical_type.fixedWidth(batch.type_length) orelse 0;
            const stored = batch.value_bytes.items;
            if (stored.len < (slot + rows) * width) return error.InvalidMetadata;
            const source = stored[slot * width ..];
            switch (node.value) {
                .fixed => @memcpy(values[0 .. rows * width], source[0 .. rows * width]),
                .int8 => try copyNarrow(i8, values, source, rows),
                .uint8 => try copyNarrow(u8, values, source, rows),
                .int16 => try copyNarrow(i16, values, source, rows),
                .uint16 => try copyNarrow(u16, values, source, rows),
                .int96 => for (0..rows) |row| {
                    const nanos = if (batch.isNull(slot + row)) 0 else try int96ToUnixNanos(source[row * 12 ..][0..12].*);
                    std.mem.writeInt(i64, values[row * 8 ..][0..8], nanos, .little);
                },
                .decimal => switch (node.physical) {
                    .int32 => for (0..rows) |row| writeWide(values[row * 16 ..][0..16], std.mem.readInt(i32, source[row * 4 ..][0..4], .little)),
                    .int64 => for (0..rows) |row| writeWide(values[row * 16 ..][0..16], std.mem.readInt(i64, source[row * 8 ..][0..8], .little)),
                    else => try copyDecimals(values, batch, slot, rows),
                },
                else => unreachable,
            }
        },
    }
}

inline fn writeWide(out: *[16]u8, value: i64) void {
    std.mem.writeInt(i64, out[0..8], value, .little);
    std.mem.writeInt(i64, out[8..16], value >> 63, .little);
}

noinline fn copyDecimals(out: []u8, batch: *const ColumnChunk, slot: usize, rows: usize) AssembleError!void {
    const width: usize = if (batch.physical_type == .fixed_len_byte_array) batch.type_length else 0;
    const stored = batch.value_bytes.items;
    const words = if (width == 0 or width > 8 or stored.len < 8) 0 else @min(rows, ((stored.len - 8) / width + 1) -| slot);
    for (0..words) |row| writeWide(out[row * 16 ..][0..16], decimalWindow(stored[(slot + row) * width ..][0..8], width));
    for (words..rows) |row| {
        const value = if (batch.isNull(slot + row)) 0 else try decimalToI128(batch.byteArray(slot + row));
        bits.storeAs(i128, out[row * 16 ..][0..16], std.mem.nativeToLittle(i128, value));
    }
}

fn copyNarrow(comptime T: type, out: []u8, source: []const u8, rows: usize) AssembleError!void {
    const values: []T = @as([*]T, @ptrCast(@alignCast(out.ptr)))[0..rows];
    if (!narrowInt32(T, values, source[0 .. rows * 4])) return error.InvalidArray;
}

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

// --- Plan construction ---

fn numberLeaves(node: *Node, next: *usize) void {
    node.first_leaf = next.*;
    if (node.kind == .primitive) next.* += 1;
    for (node.children) |child| numberLeaves(child, next);
    node.leaf_end = next.*;
}

fn prune(node: *Node, selected: []const bool) AssembleError!void {
    var kept: usize = 0;
    for (node.children) |child| {
        if (std.mem.indexOfScalar(bool, selected[child.first_leaf..child.leaf_end], true) == null) continue;
        try prune(child, selected);
        node.children[kept] = child;
        kept += 1;
    }
    if (node.kind == .map and node.children[0].children.len != 2) return error.UnsupportedNesting;
    node.children = node.children[0..kept];
}

fn checkCharacters(bytes: []const u8, starts: []const u32) AssembleError!void {
    if (bits.isAscii(bytes)) return;
    if (!bits.isUtf8(bytes)) return error.InvalidArray;
    for (starts) |start| {
        const at = start - starts[0];
        if (at < bytes.len and bytes[at] & 0xc0 == 0x80) return error.InvalidArray;
    }
}

const Role = enum { root, field, element };

fn labelOf(source: metadata.SchemaNode) ?metadata.LogicalType {
    const label = source.logical_type orelse return null;
    return if (label == .unrecognized and source.converted_type != null) null else label;
}

fn isElement(repeated: []const metadata.SchemaNode, list_name: []const u8) bool {
    const field = repeated[0];
    if (field.num_children != 1 or repeated.len < 2 or repeated[1].repetition == .repeated or std.mem.eql(u8, field.name, "array")) return true;
    const suffix = "_tuple";
    return field.name.len == list_name.len + suffix.len and std.mem.startsWith(u8, field.name, list_name) and std.mem.endsWith(u8, field.name, suffix);
}

fn parseNode(allocator: std.mem.Allocator, schema: []const metadata.SchemaNode, index: *usize, column: *usize, parent_def: u16, parent_rep: u16, role: Role) AssembleError!*Node {
    if (index.* >= schema.len) return error.InvalidSchema;
    const source = schema[index.*];
    if (std.mem.indexOfScalar(u8, source.name, 0) != null) return error.InvalidArray;
    const annotation = labelOf(source);
    var list = source.isGroup() and (if (annotation) |a| a == .list else source.converted_type == .list);
    var map = source.isGroup() and (if (annotation) |a| a == .map else source.converted_type == .map or (source.converted_type == .map_key_value and source.num_children == 1));
    const nullable = role == .field and source.repetition == .optional;
    const definition = parent_def + @intFromBool(nullable);
    const node = try allocator.create(Node);
    node.* = .{ .name = source.name, .format = "", .nullable = nullable, .definition = definition, .repetition = parent_rep, .first_leaf = column.*, .leaf_end = column.*, .kind = .primitive };
    if (role == .field and source.repetition == .repeated) {
        if (list or map) return error.UnsupportedNesting;
        node.kind = .list;
        node.format = "+l";
        node.children = try allocator.alloc(*Node, 1);
        node.children[0] = try parseNode(allocator, schema, index, column, definition + 1, parent_rep + 1, .element);
        node.leaf_end = column.*;
        return node;
    }
    index.* += 1;
    if (map and index.* < schema.len and schema[index.*].num_children == 1) {
        map = false;
        list = true;
    }
    if (source.isGroup()) {
        node.kind = if (list) .list else if (map) .map else .structure;
        node.format = if (list) "+l" else if (map) "+m" else "+s";
        if (annotation) |value| switch (value) {
            .unrecognized, .variant, .geometry, .geography, .file => {},
            else => if (!list and !map) return error.UnsupportedLogicalType,
        };
        if (list or map) {
            if (source.num_children != 1 or index.* >= schema.len) return error.UnsupportedNesting;
            const repeated = schema[index.*];
            if (repeated.repetition != .repeated or (map and repeated.num_children != 2)) return error.UnsupportedNesting;
            node.children = try allocator.alloc(*Node, 1);
            if (list) {
                const element = isElement(schema[index.*..], source.name);
                if (!element) index.* += 1;
                node.children[0] = try parseNode(allocator, schema, index, column, definition + 1, parent_rep + 1, if (element) .element else .field);
            } else {
                node.children[0] = try parseNode(allocator, schema, index, column, definition + 1, parent_rep + 1, .element);
                if (node.children[0].children[0].nullable) return error.InvalidSchema;
                node.children[0].name = "entries";
                node.children[0].children[0].name = "key";
                node.children[0].children[1].name = "value";
            }
        } else {
            node.children = try allocator.alloc(*Node, source.num_children);
            for (node.children) |*child| child.* = try parseNode(allocator, schema, index, column, definition, parent_rep, .field);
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
    var annotation = labelOf(source);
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

fn exportSchemaNode(owner: *arrow.SchemaOwner, node: *const Node) AssembleError!arrow.Schema {
    const arena = owner.arena.allocator();
    const children = try arena.alloc(*arrow.Schema, node.children.len);
    for (children, node.children) |*child, source| {
        child.* = try arena.create(arrow.Schema);
        child.*.* = try exportSchemaNode(owner, source);
    }
    const format = if (!node.view) node.format else if (node.value == .utf8) "vu" else "vz";
    var result = try owner.add(if (node.dictionary) "i" else format, node.name);
    result.flags = if (node.nullable) 2 else 0;
    result.n_children = @intCast(children.len);
    result.children = children.ptr;
    if (node.dictionary) {
        result.dictionary = try arena.create(arrow.Schema);
        result.dictionary.?.* = try owner.add(node.format, "");
    }
    return result;
}

// --- Reused buffers ---

const Pool = struct {
    allocator: std.mem.Allocator,
    spare: ?[]align(64) u8 = null,
    batches: std.ArrayList(reader_mod.ColumnChunk) = .empty,
    batch_bytes: usize = 0,
    batch_limit: usize,
    byte_limit: usize = 0,
    open: bool = true,
    references: usize = 1,

    pub fn create(allocator: std.mem.Allocator, batch_limit: usize) error{OutOfMemory}!*Pool {
        const pool = try allocator.create(Pool);
        errdefer allocator.destroy(pool);
        pool.* = .{ .allocator = allocator, .batch_limit = batch_limit };
        try pool.batches.ensureTotalCapacity(allocator, batch_limit);
        return pool;
    }

    pub fn close(pool: *Pool) void {
        pool.open = false;
        pool.freeStorage();
    }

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

    pub fn trimTo(pool: *Pool, limit: usize) void {
        while (pool.heldBytes() > limit and pool.batches.items.len > 0) {
            var batch = pool.takeBatch().?;
            batch.deinit(pool.allocator);
        }
        if (pool.heldBytes() > limit) {
            if (pool.spare) |spare| pool.allocator.free(spare);
            pool.spare = null;
        }
    }

    pub fn heldBytes(pool: *const Pool) usize {
        return (if (pool.spare) |spare| spare.len else 0) + pool.batch_bytes;
    }

    pub fn takeBatch(pool: *Pool) ?reader_mod.ColumnChunk {
        var batch = pool.batches.pop() orelse return null;
        pool.batch_bytes -= decode.batchBytes(&batch);
        return batch;
    }

    pub fn giveBatch(pool: *Pool, batch: *reader_mod.ColumnChunk) void {
        defer batch.* = .{};
        const bytes = decode.batchBytes(batch);
        if (pool.open and pool.batches.items.len < pool.batch_limit and bytes > 0 and pool.heldBytes() + bytes <= pool.byte_limit) {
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
        return pool.allocator.alignedAlloc(u8, .@"64", size + size / 8);
    }

    pub fn give(pool: *Pool, block: []align(64) u8) void {
        if (!pool.open or pool.batch_bytes + block.len > pool.byte_limit) return pool.allocator.free(block);
        if (pool.spare) |spare| {
            if (spare.len >= block.len) return pool.allocator.free(block);
            pool.allocator.free(spare);
        }
        pool.spare = block;
    }
};

const BlockOwner = struct {
    allocator: std.mem.Allocator,
    block: []align(64) u8,
    references: usize,
    pool: ?*Pool,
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

// --- Decimals and old timestamps ---

const unix_epoch_julian_day = 2_440_588;
const nanos_per_day: i64 = 86_400 * std.time.ns_per_s;

fn int96ToUnixNanos(value: [12]u8) error{TimestampOutOfRange}!i64 {
    const nanos_of_day = std.mem.readInt(i64, value[0..8], .little);
    const julian_day = std.mem.readInt(i32, value[8..12], .little);
    if (nanos_of_day < 0 or nanos_of_day >= nanos_per_day) return error.TimestampOutOfRange;
    const days = @as(i64, julian_day) - unix_epoch_julian_day;
    const nanos = @as(i128, days) * nanos_per_day + nanos_of_day;
    return std.math.cast(i64, nanos) orelse error.TimestampOutOfRange;
}

fn decimalWindow(window: *const [8]u8, width: usize) i64 {
    std.debug.assert(width >= 1 and width <= 8);
    const raw: i64 = @bitCast(std.mem.readInt(u64, window, .big));
    const shift: u6 = @intCast(64 - 8 * width);
    return raw >> shift;
}

fn decimalToI128(bytes: []const u8) error{DecimalOutOfRange}!i128 {
    if (bytes.len == 0) return 0;
    const negative = bytes[0] & 0x80 != 0;
    const extend: u8 = if (negative) 0xff else 0;
    var start: usize = 0;
    if (bytes.len > 16) {
        start = bytes.len - 16;
        for (bytes[0..start]) |byte| if (byte != extend) return error.DecimalOutOfRange;
        if ((bytes[start] & 0x80 != 0) != negative) return error.DecimalOutOfRange;
    }
    var value: u128 = if (negative) std.math.maxInt(u128) else 0;
    for (bytes[start..]) |byte| value = (value << 8) | byte;
    return @bitCast(value);
}

// --- Filters ---

pub const Literal = union(enum) {
    signed: i64,
    unsigned: u64,
    float: f64,
    bytes: []const u8,
};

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

pub const Term = struct {
    field: ?usize = null,
    column: ?usize = null,
    op: Op,
};

pub const PredicateError = error{ InvalidPredicate, UnsupportedPredicate };

const FilterColumn = struct {
    physical: metadata.PhysicalType,
    unsigned: bool = false,
    decimal: bool = false,
};

fn columnOf(column: metadata.Column, node: metadata.SchemaNode) FilterColumn {
    return .{ .physical = column.physical_type, .unsigned = isUnsigned(node), .decimal = isDecimal(node) };
}

fn isUnsigned(node: metadata.SchemaNode) bool {
    if (labelOf(node)) |label| return switch (label) {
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
    if (labelOf(node)) |label| return label == .decimal;
    return node.converted_type == .decimal;
}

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

fn integerMax(physical: metadata.PhysicalType, unsigned: bool) i128 {
    return switch (physical) {
        .int32 => if (unsigned) std.math.maxInt(u32) else std.math.maxInt(i32),
        .int64 => if (unsigned) std.math.maxInt(u64) else std.math.maxInt(i64),
        else => unreachable,
    };
}

fn integerLiteral(value: Literal) ?i128 {
    return switch (value) {
        .signed => |s| s,
        .unsigned => |u| u,
        else => null,
    };
}

fn checkValue(column: FilterColumn, value: Literal) PredicateError!void {
    switch (column.physical) {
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

const Order = enum {
    unordered,
    type_defined,
    ieee_754_total,
};

const Bounds = struct {
    rows: u64,
    nulls: ?u64 = null,
    min: ?[]const u8 = null,
    max: ?[]const u8 = null,
    order: Order = .type_defined,
};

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

fn statsOrder(orders: []const metadata.ColumnOrder, column: usize, physical: metadata.PhysicalType) Order {
    if (column >= orders.len) return .unordered;
    return switch (orders[column]) {
        .type_defined => .type_defined,
        .ieee_754_total => if (physical == .float or physical == .double) .ieee_754_total else .unordered,
        .int96_timestamp, .unrecognized => .unordered,
    };
}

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

fn rounded(column: FilterColumn, value: Literal) Literal {
    return if (column.physical == .float and value == .float) .{ .float = @as(f32, @floatCast(value.float)) } else value;
}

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

fn mayMatch(op: Op, column: FilterColumn, bounds: Bounds) bool {
    switch (op) {
        .is_null => return if (bounds.nulls) |nulls| nulls > 0 else true,
        .is_not_null => return if (bounds.nulls) |nulls| nulls < bounds.rows else true,
        else => {},
    }
    if (bounds.nulls) |nulls| if (nulls >= bounds.rows) return false;
    if (bounds.order == .unordered) return true;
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

const Interval = struct {
    start: u64,
    end: u64,
};

fn pageRanges(allocator: std.mem.Allocator, spans: *std.ArrayList(Interval), op: Op, column: FilterColumn, rows: u64, locations: []const metadata.PageLocation, index: metadata.ColumnIndex, order: Order) error{ OutOfMemory, InvalidMetadata }!void {
    for (locations, 0..) |location, page| {
        const start: u64 = @intCast(location.first_row);
        const end: u64 = if (page + 1 < locations.len) @intCast(locations[page + 1].first_row) else rows;
        if (end < start or end > rows) return error.InvalidMetadata;
        const page_rows = end - start;
        const all_null = index.null_pages[page];
        const bounds: Bounds = .{
            .rows = page_rows,
            .nulls = if (all_null) page_rows else if (index.null_counts) |counts| countOf(counts[page], page_rows) else null,
            .min = if (all_null) null else index.min_values[page],
            .max = if (all_null) null else index.max_values[page],
            .order = order,
        };
        if (start == end or !mayMatch(op, column, bounds)) continue;
        const last = spans.items.len -% 1;
        if (spans.items.len > 0 and spans.items[last].end == start) spans.items[last].end = end else try spans.append(allocator, .{ .start = start, .end = end });
    }
}

fn countOf(count: i64, rows: u64) ?u64 {
    if (count < 0) return null;
    const value: u64 = @intCast(count);
    return if (value > rows) null else value;
}

fn intersect(allocator: std.mem.Allocator, a: []const Interval, b: []const Interval) error{OutOfMemory}!std.ArrayList(Interval) {
    var both: std.ArrayList(Interval) = .empty;
    errdefer both.deinit(allocator);
    var i: usize = 0;
    var j: usize = 0;
    while (i < a.len and j < b.len) {
        const start = @max(a[i].start, b[j].start);
        const end = @min(a[i].end, b[j].end);
        if (start < end) try both.append(allocator, .{ .start = start, .end = end });
        if (a[i].end < b[j].end) i += 1 else j += 1;
    }
    return both;
}

// --- Tests ---

const gpa = std.testing.allocator;

test "[unit] - [record batch]: only TYPE_ORDER and IEEE total order on a float give usable bounds" {
    const orders = [_]metadata.ColumnOrder{ .type_defined, .ieee_754_total, .ieee_754_total, .int96_timestamp, .unrecognized };
    try std.testing.expectEqual(Order.type_defined, statsOrder(&orders, 0, .int64));
    try std.testing.expectEqual(Order.ieee_754_total, statsOrder(&orders, 1, .double));
    try std.testing.expectEqual(Order.ieee_754_total, statsOrder(&orders, 2, .float));
    try std.testing.expectEqual(Order.unordered, statsOrder(&orders, 1, .int64));
    try std.testing.expectEqual(Order.unordered, statsOrder(&orders, 3, .int96));
    try std.testing.expectEqual(Order.unordered, statsOrder(&orders, 4, .int64));
    try std.testing.expectEqual(Order.unordered, statsOrder(&orders, 5, .double));
}

test "[unit] - [record batch]: compacts a window to the entries no batch has taken" {
    var leaf: Leaf = undefined;
    leaf.at = .{ .entry = 2, .slot = 2 };
    leaf.pages.batch = .{ .physical_type = .int32, .layout = .spaced };
    var remap: std.ArrayList(u32) = .empty;
    defer remap.deinit(gpa);
    defer leaf.pages.batch.deinit(gpa);
    try leaf.pages.batch.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(&[_]i32{ 10, 11, 12, 13 }));
    leaf.pages.batch.len = 4;
    leaf.pages.batch.value_count = 4;
    const storage = leaf.pages.batch.value_bytes.allocatedSlice();
    try compact(gpa, &leaf, &remap);
    try std.testing.expectEqual(Place{}, leaf.at);
    try std.testing.expectEqual(@as(usize, 2), leaf.pages.batch.len);
    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&[_]i32{ 12, 13 }), leaf.pages.batch.valueBytes());
    try std.testing.expectEqual(storage.ptr, leaf.pages.batch.value_bytes.allocatedSlice().ptr);
    try std.testing.expectEqual(storage.len, leaf.pages.batch.value_bytes.capacity);
}

test "[property] - [record batch]: a shifted window holds what a copy of its entries holds" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var remap: std.ArrayList(u32) = .empty;
    defer remap.deinit(gpa);
    for (0..300) |round| {
        const nested = round % 2 == 0;
        var window: ColumnChunk = .{ .layout = .spaced, .physical_type = ([_]metadata.PhysicalType{ .int64, .boolean, .byte_array })[round % 3] };
        defer window.deinit(gpa);
        window.max_repetition_level = @intFromBool(nested);
        window.max_definition_level = if (nested) 3 else 1;
        window.element_definition_level = if (nested) 2 else 0;
        if (window.physical_type == .byte_array) try window.offsets.append(gpa, 0);
        for (0..random.uintAtMost(usize, 200)) |i| {
            const definition: u16 = if (nested) random.uintAtMost(u16, 3) else random.uintAtMost(u16, 1);
            if (nested) {
                try window.def_levels.append(gpa, definition);
                try window.rep_levels.append(gpa, if (i == 0 or definition < 2) 0 else random.uintAtMost(u16, 1));
            }
            const present = definition == window.max_definition_level;
            window.len += 1;
            window.null_entries += @intFromBool(!present);
            if (definition < window.element_definition_level) continue;
            const slot = window.value_count;
            if (slot % 8 == 0) try window.validity_bits.append(gpa, 0);
            if (present) bits.set(window.validity_bits.items, slot, true) else window.null_slots += 1;
            switch (window.physical_type) {
                .boolean => {
                    if (slot % 8 == 0) try window.value_bytes.append(gpa, 0);
                    bits.set(window.value_bytes.items, slot, present and random.boolean());
                },
                .byte_array => {
                    for (0..if (present) random.uintAtMost(usize, 9) else 0) |_| try window.bytes.append(gpa, random.int(u8));
                    try window.offsets.append(gpa, @intCast(window.bytes.items.len));
                },
                else => try window.value_bytes.appendSlice(gpa, std.mem.asBytes(&@as(u64, if (present) random.int(u64) else 0))),
            }
            window.value_count += 1;
        }
        const entry = random.uintAtMost(usize, window.len);
        const at: Place = .{ .entry = entry, .slot = if (nested) bits.countAtLeast(window.def_levels.items[0..entry], 2) else entry };
        var copy: ColumnChunk = .{};
        defer copy.deinit(gpa);
        try copyRange(gpa, &copy, &window, at, .endOf(&window), &remap);
        try shiftWindow(&window, at);
        inline for (.{ "len", "value_count", "null_slots", "null_entries" }) |name| try std.testing.expectEqual(@field(copy, name), @field(window, name));
        if (copy.len > 0) inline for (.{ "def_levels", "rep_levels", "offsets", "bytes" }) |name| {
            const Item = std.meta.Elem(@TypeOf(@field(copy, name).items));
            try std.testing.expectEqualSlices(Item, @field(copy, name).items, @field(window, name).items);
        };
        for (0..copy.value_count) |i| {
            try std.testing.expectEqual(copy.isNull(i), window.isNull(i));
            if (copy.physical_type == .boolean) try std.testing.expectEqual(copy.boolean(i), window.boolean(i));
        }
        if (copy.physical_type == .int64) try std.testing.expectEqualSlices(u8, copy.value_bytes.items, window.value_bytes.items);
    }
}

test "[unit] - [record batch]: a window moves into released storage with its entries and its capacity" {
    var list: std.ArrayList(u32) = .empty;
    defer list.deinit(gpa);
    try list.appendSlice(gpa, &.{ 7, 8, 9 });
    var storage: std.ArrayList(u32) = .empty;
    defer storage.deinit(gpa);
    try storage.ensureTotalCapacityPrecise(gpa, 1000);
    const released = storage.allocatedSlice().ptr;
    try moveInto(gpa, &list, &storage, 1000);
    try std.testing.expectEqual(released, list.items.ptr);
    try std.testing.expectEqualSlices(u32, &.{ 7, 8, 9 }, list.items);
    try moveInto(gpa, &list, &storage, 2000);
    try std.testing.expect(list.capacity >= 2000);
    try std.testing.expectEqualSlices(u32, &.{ 7, 8, 9 }, list.items);
    const kept = list.items.ptr;
    try moveInto(gpa, &list, &storage, 10);
    try std.testing.expectEqual(kept, list.items.ptr);
}

test "[failure] - [record batch]: a row group over the group budget fails and returns no part of it" {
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
    const group_cost = 13 * values.len;
    try std.testing.expectError(error.OutputTooLarge, readGroup(gpa, &reader, 0, null, group_cost - 1));
    try std.testing.expectError(error.OutputTooLarge, readGroup(gpa, &reader, 0, null, 10_000));
    var whole = try readGroup(gpa, &reader, 0, null, group_cost);
    defer whole.deinit();
    try std.testing.expectEqual(@as(i64, values.len), whole.array.length);
}

test "[edge] - [record pool]: a released block stays only while the pool is open and has room for it" {
    const pool = try Pool.create(gpa, 1);
    pool.byte_limit = 128;
    pool.give(try gpa.alignedAlloc(u8, .@"64", 192));
    try std.testing.expectEqual(@as(usize, 0), pool.heldBytes());
    pool.give(try gpa.alignedAlloc(u8, .@"64", 128));
    try std.testing.expectEqual(@as(usize, 128), pool.heldBytes());
    const block = try pool.take(100);
    try std.testing.expectEqual(@as(usize, 128), block.len);
    pool.close();
    pool.give(block);
    try std.testing.expectEqual(@as(usize, 0), pool.heldBytes());
    pool.release();
}

test "[unit] - [int96]: converts Spark timestamps and rejects out-of-range days" {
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
    const nan_min: Bounds = .{ .rows = 4, .nulls = 0, .min = &nan_bytes, .max = &one };
    try std.testing.expect(mayMatch(.{ .lt = .{ .float = 0.0 } }, column, nan_min));
    try std.testing.expect(!mayMatch(.{ .gt = .{ .float = 100.0 } }, column, nan_min));
    const short: Bounds = .{ .rows = 4, .nulls = 0, .min = "abc", .max = "abc" };
    try std.testing.expect(mayMatch(.{ .eq = .{ .float = 5.0 } }, column, short));
}

test "[unit] - [predicate]: a FLOAT row stays when either width of the literal matches it" {
    const column: FilterColumn = .{ .physical = .float };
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
    const locations = [_]metadata.PageLocation{
        .{ .offset = 4, .compressed_size = 10, .first_row = 0 },
        .{ .offset = 20, .compressed_size = 10, .first_row = 10 },
        .{ .offset = 40, .compressed_size = 10, .first_row = 20 },
        .{ .offset = 60, .compressed_size = 10, .first_row = 30 },
    };
    const firsts = [_]i64{ 0, 10, 20, 30 };
    const lasts = [_]i64{ 9, 19, 29, 39 };
    const third_is_null = [_]bool{ false, false, true, false };
    const index: metadata.ColumnIndex = .{
        .null_pages = &third_is_null,
        .min_values = &.{ std.mem.asBytes(&firsts[0]), std.mem.asBytes(&firsts[1]), "", std.mem.asBytes(&firsts[3]) },
        .max_values = &.{ std.mem.asBytes(&lasts[0]), std.mem.asBytes(&lasts[1]), "", std.mem.asBytes(&lasts[3]) },
    };
    const without_nulls = [_]Interval{ .{ .start = 0, .end = 20 }, .{ .start = 30, .end = 40 } };
    for ([_]Op{ .{ .ge = .{ .signed = 5 } }, .is_not_null }) |op| {
        var spans: std.ArrayList(Interval) = .empty;
        defer spans.deinit(gpa);
        try pageRanges(gpa, &spans, op, .{ .physical = .int64 }, 40, &locations, index, .type_defined);
        try std.testing.expectEqualSlices(Interval, &without_nulls, spans.items);
    }
    var both = try intersect(gpa, &without_nulls, &.{.{ .start = 5, .end = 35 }});
    defer both.deinit(gpa);
    try std.testing.expectEqualSlices(Interval, &.{ .{ .start = 5, .end = 20 }, .{ .start = 30, .end = 35 } }, both.items);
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
    const with_nulls: Bounds = .{ .rows = 4, .nulls = 1, .min = &nan_bytes, .max = &nan_bytes, .order = .ieee_754_total };
    try std.testing.expect(!mayMatch(.{ .ge = .{ .float = 0.0 } }, column, with_nulls));
    try std.testing.expect(mayMatch(.is_null, column, with_nulls));
    try std.testing.expect(mayMatch(.is_not_null, column, with_nulls));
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

const Shape = struct { def: u16 = 0, rep: u16 = 0, element: u16 = 0 };

fn appendSlot(comptime T: type, batch: *ColumnChunk, value: ?T) !void {
    const slot = batch.value_count;
    const byte_starts = slot % 8 == 0;
    if (batch.max_definition_level > 0) {
        if (byte_starts) try batch.validity_bits.append(gpa, 0);
        bits.set(batch.validity_bits.items, slot, value != null);
    }
    batch.value_count += 1;
    batch.null_slots += @intFromBool(value == null);
    switch (T) {
        bool => {
            if (byte_starts) try batch.value_bytes.append(gpa, 0);
            bits.set(batch.value_bytes.items, slot, value orelse false);
        },
        []const u8 => {
            if (slot == 0) try batch.offsets.append(gpa, 0);
            try batch.bytes.appendSlice(gpa, value orelse "");
            try batch.offsets.append(gpa, @intCast(batch.bytes.items.len));
        },
        else => try batch.value_bytes.appendSlice(gpa, std.mem.asBytes(&(value orelse std.mem.zeroes(T)))),
    }
}

fn leafOf(comptime T: type, physical: metadata.PhysicalType, shape: Shape, defs: []const u16, reps: []const u16, present: []const T) !ColumnChunk {
    var batch: ColumnChunk = .{ .physical_type = physical, .max_definition_level = shape.def, .max_repetition_level = shape.rep, .element_definition_level = shape.element, .len = defs.len };
    errdefer batch.deinit(gpa);
    if (physical == .fixed_len_byte_array) batch.type_length = @sizeOf(T);
    var taken: usize = 0;
    for (defs) |def| {
        const holds = def == shape.def;
        if (def >= shape.element) try appendSlot(T, &batch, if (holds) present[taken] else null);
        taken += @intFromBool(holds);
    }
    batch.null_entries = defs.len - taken;
    if (shape.def > 1 or shape.rep > 0) try batch.def_levels.appendSlice(gpa, defs);
    try batch.rep_levels.appendSlice(gpa, reps);
    batch.row_count = rowCountOf(&batch);
    return batch;
}

fn windowOf(batch: *const ColumnChunk, from: usize, to: usize) LeafWindow {
    var window: LeafWindow = .{ .batch = batch, .from = .endOf(batch), .to = .endOf(batch) };
    var place: Place = .{};
    var row: usize = 0;
    for (0..batch.len) |entry| {
        if (batch.max_repetition_level == 0 or batch.rep_levels.items[entry] == 0) {
            if (row == from) window.from = place;
            if (row == to) window.to = place;
            row += 1;
        }
        const level = if (batch.definitionLevels()) |levels| levels[entry] else batch.element_definition_level;
        place = place.after(.{ .entry = 1, .slot = @intFromBool(level >= batch.element_definition_level) });
    }
    return window;
}

fn render(out: *std.Io.Writer, schema: *const arrow.Schema, array: *const arrow.Array, row: usize) !void {
    const buffers = array.buffers.?;
    if (buffers[0]) |validity| if (!bits.get(@as([*]const u8, @ptrCast(validity))[0 .. row / 8 + 1], row)) return out.writeAll("null");
    const format = std.mem.span(schema.format.?);
    if (std.mem.eql(u8, format, "+s")) {
        try out.writeByte('{');
        for (0..@intCast(array.n_children)) |i| {
            if (i > 0) try out.writeByte(' ');
            try render(out, schema.children.?[i], array.children.?[i], row);
        }
        return out.writeByte('}');
    }
    const values: [*]const u8 = @ptrCast(buffers[1].?);
    if (format[0] == '+' or format[0] == 'u' or format[0] == 'z') {
        const offsets: [*]align(1) const i32 = @ptrCast(values);
        const from: usize = @intCast(offsets[row]);
        const to: usize = @intCast(offsets[row + 1]);
        if (format[0] != '+') return out.print("'{s}'", .{@as([*]const u8, @ptrCast(buffers[2].?))[from..to]});
        try out.writeByte('[');
        for (from..to) |element| {
            if (element > from) try out.writeByte(' ');
            try render(out, schema.children.?[0], array.children.?[0], element);
        }
        return out.writeByte(']');
    }
    switch (format[0]) {
        'b' => try out.print("{}", .{bits.get(values[0 .. row / 8 + 1], row)}),
        'w' => {
            const width = try std.fmt.parseInt(usize, format[2..], 10);
            try out.print("{x}", .{values[row * width ..][0..width]});
        },
        inline 'c', 'C', 's', 'i', 'l', 'g', 'd', 't' => |kind| {
            const T = switch (kind) {
                'c' => i8,
                'C' => u8,
                's' => i16,
                'i' => i32,
                'l', 't' => i64,
                'g' => f64,
                'd' => i128,
                else => comptime unreachable,
            };
            try out.print("{d}", .{@as([*]align(1) const T, @ptrCast(values))[row]});
        },
        else => return error.UnknownFormat,
    }
}

fn expectRows(schema: []const metadata.SchemaNode, batches: []ColumnChunk, from: usize, to: usize, expected: []const []const u8) !void {
    var plan = try Plan.init(gpa, schema, batches.len, .{});
    defer plan.deinit();
    var exported = try plan.exportSchema(gpa);
    defer exported.release.?(&exported);
    for (plan.columns, batches) |*window, *batch| window.* = windowOf(batch, from, to);
    var array = try assemble(gpa, &plan, to - from, null, &.{});
    defer array.release.?(&array);
    var text: std.Io.Writer.Allocating = .init(gpa);
    defer text.deinit();
    for (expected, 0..) |rows, field| {
        text.clearRetainingCapacity();
        for (0..to - from) |row| {
            if (row > 0) try text.writer.writeByte(' ');
            try render(&text.writer, exported.children.?[field], array.children.?[field], row);
        }
        try std.testing.expectEqualStrings(rows, text.written());
    }
}

fn expectFailure(expected: anyerror, schema: []const metadata.SchemaNode, batches: []ColumnChunk) !void {
    var plan = try Plan.init(gpa, schema, batches.len, .{});
    defer plan.deinit();
    for (plan.columns, batches) |*window, *batch| window.* = .{ .batch = batch, .to = .endOf(batch) };
    try std.testing.expectError(expected, assemble(gpa, &plan, batches[0].row_count, null, &.{}));
}

fn freeAll(batches: []ColumnChunk) void {
    for (batches) |*batch| batch.deinit(gpa);
}

const flat_schema = [_]metadata.SchemaNode{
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
    .{ .name = "decimal", .physical_type = .int32, .repetition = .optional, .logical_type = .{ .decimal = .{ .precision = 5, .scale = 2 } } },
    .{ .name = "time96", .physical_type = .int96, .repetition = .optional },
    .{ .name = "group", .repetition = .optional, .num_children = 2 },
    .{ .name = "i32", .physical_type = .int32, .repetition = .optional },
    .{ .name = "text", .physical_type = .byte_array, .repetition = .optional, .logical_type = .string },
    .{ .name = "record", .repetition = .required, .num_children = 1 },
    .{ .name = "i64", .physical_type = .int64, .repetition = .required },
};

fn epochNanos(nanos: i64) [12]u8 {
    var value: [12]u8 = undefined;
    std.mem.writeInt(i64, value[0..8], nanos, .little);
    std.mem.writeInt(i32, value[8..12], unix_epoch_julian_day, .little);
    return value;
}

fn flatLeaves() ![14]ColumnChunk {
    const optional: Shape = .{ .def = 1 };
    const in_group: Shape = .{ .def = 2 };
    return .{
        try leafOf(i32, .int32, .{}, &.{ 0, 0, 0, 0, 0 }, &.{}, &.{ 1, -2, 3, -4, 5 }),
        try leafOf(i32, .int32, optional, &.{ 1, 0, 1, 1, 1 }, &.{}, &.{ 300, -5, -32768, 32767 }),
        try leafOf(i32, .int32, optional, &.{ 1, 1, 0, 1, 1 }, &.{}, &.{ 0, 255, 7, 1 }),
        try leafOf(i64, .int64, optional, &.{ 0, 1, 1, 1, 0 }, &.{}, &.{ 1 << 40, -7, 8 }),
        try leafOf(f64, .double, optional, &.{ 1, 1, 0, 1, 1 }, &.{}, &.{ 1.5, -2.25, 3, 4.5 }),
        try leafOf(bool, .boolean, optional, &.{ 1, 1, 1, 0, 1 }, &.{}, &.{ true, false, true, true }),
        try leafOf([]const u8, .byte_array, optional, &.{ 1, 0, 1, 1, 1 }, &.{}, &.{ "abc", "", "é", "ß" }),
        try leafOf([]const u8, .byte_array, optional, &.{ 1, 0, 1, 1, 1 }, &.{}, &.{ "\xff", "a", "", "bc" }),
        try leafOf([4]u8, .fixed_len_byte_array, optional, &.{ 1, 1, 0, 1, 1 }, &.{}, &.{ .{ 1, 2, 3, 4 }, .{ 0, 0, 0, 0 }, .{ 9, 9, 9, 9 }, .{ 0xaa, 0, 0, 1 } }),
        try leafOf(i32, .int32, optional, &.{ 1, 1, 0, 1, 1 }, &.{}, &.{ 12345, -1, 99999, -99999 }),
        try leafOf([12]u8, .int96, optional, &.{ 1, 0, 1, 1, 1 }, &.{}, &.{ epochNanos(1000), epochNanos(3000), epochNanos(0), epochNanos(5) }),
        try leafOf(i32, .int32, in_group, &.{ 2, 1, 0, 2, 1 }, &.{}, &.{ 10, 40 }),
        try leafOf([]const u8, .byte_array, in_group, &.{ 2, 2, 0, 1, 2 }, &.{}, &.{ "a", "bb", "e" }),
        try leafOf(i64, .int64, .{}, &.{ 0, 0, 0, 0, 0 }, &.{}, &.{ 0, 100, 200, 300, 400 }),
    };
}

test "[unit] - [record]: every kind of flat leaf becomes its Arrow values, from any row on" {
    var leaves = try flatLeaves();
    defer freeAll(&leaves);
    try expectRows(&flat_schema, &leaves, 0, 5, &.{
        "1 -2 3 -4 5",
        "300 null -5 -32768 32767",
        "0 255 null 7 1",
        "null 1099511627776 -7 8 null",
        "1.5 -2.25 null 3 4.5",
        "true false true null true",
        "'abc' null '' 'é' 'ß'",
        "'\xff' null 'a' '' 'bc'",
        "01020304 00000000 null 09090909 aa000001",
        "12345 -1 null 99999 -99999",
        "1000 null 3000 0 5",
        "{10 'a'} {null 'bb'} null {40 null} {null 'e'}",
        "{0} {100} {200} {300} {400}",
    });
    try expectRows(&flat_schema, &leaves, 1, 4, &.{
        "-2 3 -4",
        "null -5 -32768",
        "255 null 7",
        "1099511627776 -7 8",
        "-2.25 null 3",
        "false true null",
        "null '' 'é'",
        "null 'a' ''",
        "00000000 null 09090909",
        "-1 null 99999",
        "null 3000 0",
        "{null 'bb'} null {40 null}",
        "{100} {200} {300}",
    });
}

test "[edge] - [record]: narrowInt32 accepts the bounds of each narrow type and refuses one past them" {
    inline for (.{ i8, u8, i16, u16 }) |T| {
        const low: i32 = if (@typeInfo(T).int.signedness == .signed) std.math.minInt(T) else 0;
        const high: i32 = std.math.maxInt(T);
        const vector_and_tail = [_]i32{ low, high, 0, low, high, high, low, 1, low, high, 0 };
        var out: [vector_and_tail.len]T = undefined;
        try std.testing.expect(narrowInt32(T, &out, std.mem.sliceAsBytes(&vector_and_tail)));
        for (vector_and_tail, out) |value, item| try std.testing.expectEqual(value, @as(i32, item));
        for ([_]usize{ 5, 9 }) |at| for ([_]i32{ high + 1, low - 1 }) |past| {
            var changed = vector_and_tail;
            changed[at] = past;
            try std.testing.expect(!narrowInt32(T, &out, std.mem.sliceAsBytes(&changed)));
        };
    }
}

test "[failure] - [record]: refuses text that is no UTF-8, and a character cut between two values" {
    const schema = [_]metadata.SchemaNode{
        .{ .name = "schema", .num_children = 1 },
        .{ .name = "text", .physical_type = .byte_array, .repetition = .optional, .logical_type = .string },
    };
    for ([_][2][]const u8{ .{ "\xc3", "\xa9" }, .{ "ok", "\xff" } }) |values| {
        var leaves = [_]ColumnChunk{try leafOf([]const u8, .byte_array, .{ .def = 1 }, &.{ 1, 1 }, &.{}, &values)};
        defer freeAll(&leaves);
        try expectFailure(error.InvalidArray, &schema, &leaves);
    }
}

const list_schema = [_]metadata.SchemaNode{
    .{ .name = "schema", .num_children = 1 },
    .{ .name = "xs", .repetition = .optional, .num_children = 1, .logical_type = .list },
    .{ .name = "list", .repetition = .repeated, .num_children = 1 },
    .{ .name = "element", .physical_type = .int32, .repetition = .optional },
};
const struct_list_schema = list_schema[0..3].* ++ [_]metadata.SchemaNode{
    .{ .name = "element", .repetition = .optional, .num_children = 2 },
    .{ .name = "a", .physical_type = .int32, .repetition = .optional },
    .{ .name = "b", .physical_type = .int32, .repetition = .optional },
};
const nested_list_schema = list_schema[0..3].* ++ [_]metadata.SchemaNode{
    .{ .name = "inner", .repetition = .optional, .num_children = 1, .logical_type = .list },
    list_schema[2],
    list_schema[3],
};
const group_and_list_schema = [_]metadata.SchemaNode{
    .{ .name = "schema", .num_children = 1 },
    .{ .name = "group", .repetition = .optional, .num_children = 2 },
    .{ .name = "id", .physical_type = .int32, .repetition = .required },
} ++ list_schema[1..].*;

test "[unit] - [record]: lists of values, of structs, and of lists come from the levels, whichever records are taken" {
    var values = [_]ColumnChunk{try leafOf(i32, .int32, .{ .def = 3, .rep = 1, .element = 2 }, &.{ 0, 1, 3, 2, 3, 1, 2, 3 }, &.{ 0, 0, 0, 1, 1, 0, 0, 0 }, &.{ 1, 3, 7 })};
    defer freeAll(&values);
    try expectRows(&list_schema, &values, 0, 6, &.{"null [] [1 null 3] [] [null] [7]"});
    try expectRows(&list_schema, &values, 0, 2, &.{"null []"});
    try expectRows(&list_schema, &values, 2, 6, &.{"[1 null 3] [] [null] [7]"});

    const in_struct: Shape = .{ .def = 4, .rep = 1, .element = 2 };
    var structs = [_]ColumnChunk{
        try leafOf(i32, .int32, in_struct, &.{ 0, 4, 2, 1, 3 }, &.{ 0, 0, 1, 0, 0 }, &.{1}),
        try leafOf(i32, .int32, in_struct, &.{ 0, 4, 2, 1, 4 }, &.{ 0, 0, 1, 0, 0 }, &.{ 2, 5 }),
    };
    defer freeAll(&structs);
    try expectRows(&struct_list_schema, &structs, 0, 4, &.{"null [{1 2} null] [] [{null 5}]"});
    try expectRows(&struct_list_schema, &structs, 1, 3, &.{"[{1 2} null] []"});

    var lists = [_]ColumnChunk{try leafOf(i32, .int32, .{ .def = 5, .rep = 2, .element = 4 }, &.{ 0, 1, 5, 5, 2, 3, 5, 4 }, &.{ 0, 0, 0, 2, 1, 1, 0, 0 }, &.{ 1, 2, 5 })};
    defer freeAll(&lists);
    try expectRows(&nested_list_schema, &lists, 0, 5, &.{"null [] [[1 2] null []] [[5]] [[null]]"});
    try expectRows(&nested_list_schema, &lists, 2, 4, &.{"[[1 2] null []] [[5]]"});
}

test "[unit] - [record]: a repeated field without a label is a list of its values, which are never null" {
    const schema = [_]metadata.SchemaNode{
        .{ .name = "schema", .num_children = 2 },
        .{ .name = "xs", .physical_type = .int32, .repetition = .repeated },
        .{ .name = "group", .repetition = .optional, .num_children = 1 },
        .{ .name = "ys", .repetition = .repeated, .num_children = 2 },
        .{ .name = "a", .physical_type = .int32, .repetition = .required },
        .{ .name = "bs", .physical_type = .int32, .repetition = .repeated },
    };
    var leaves = [_]ColumnChunk{
        try leafOf(i32, .int32, .{ .def = 1, .rep = 1, .element = 1 }, &.{ 1, 1, 0, 1 }, &.{ 0, 1, 0, 0 }, &.{ 1, 2, 3 }),
        try leafOf(i32, .int32, .{ .def = 2, .rep = 1, .element = 2 }, &.{ 0, 1, 2, 2 }, &.{ 0, 0, 0, 1 }, &.{ 4, 5 }),
        try leafOf(i32, .int32, .{ .def = 3, .rep = 2, .element = 3 }, &.{ 0, 1, 3, 3, 2 }, &.{ 0, 0, 0, 2, 1 }, &.{ 6, 7 }),
    };
    defer freeAll(&leaves);
    try expectRows(&schema, &leaves, 0, 3, &.{ "[1 2] [] [3]", "null {[]} {[{4 [6 7]} {5 []}]}" });
    var plan = try Plan.init(gpa, &schema, leaves.len, .{});
    defer plan.deinit();
    for ([_]*const Node{ plan.root.children[0], plan.root.children[1].children[0] }) |list| {
        try std.testing.expect(!list.nullable and !list.children[0].nullable);
        try std.testing.expectEqualStrings(list.name, list.children[0].name);
    }
    for ([_]metadata.LogicalType{ .list, .map }) |label| {
        var labelled = schema;
        labelled[3].logical_type = label;
        try std.testing.expectError(error.UnsupportedNesting, Plan.init(gpa, &labelled, leaves.len, .{}));
    }
}

test "[unit] - [record]: older lists and maps have the elements that the rules of the format give them" {
    const Element = metadata.SchemaNode;
    const a: Element = .{ .name = "a", .physical_type = .int32, .repetition = .required };
    const as: Element = .{ .name = "as", .physical_type = .int32, .repetition = .repeated };
    const Case = struct { nodes: []const Element, label: metadata.ConvertedType = .list, expected: []const u8 };
    const cases = [_]Case{
        .{ .nodes = &.{as}, .expected = "null [] [1 2]" },
        .{ .nodes = &.{ .{ .name = "element", .repetition = .repeated, .num_children = 2 }, a, a }, .expected = "null [] [{1 1} {2 2}]" },
        .{ .nodes = &.{ .{ .name = "array", .repetition = .repeated, .num_children = 1 }, a }, .expected = "null [] [{1} {2}]" },
        .{ .nodes = &.{ .{ .name = "xs_tuple", .repetition = .repeated, .num_children = 1 }, a }, .expected = "null [] [{1} {2}]" },
        .{ .nodes = &.{ .{ .name = "ys_tuple", .repetition = .repeated, .num_children = 1 }, a }, .expected = "null [] [1 2]" },
        .{ .nodes = &.{ .{ .name = "element", .repetition = .repeated, .num_children = 1 }, a }, .expected = "null [] [1 2]" },
        .{ .nodes = &.{ .{ .name = "map", .repetition = .repeated, .num_children = 2 }, a, a }, .label = .map_key_value, .expected = "null [] [{1 1} {2 2}]" },
        .{ .nodes = &.{ .{ .name = "key_value", .repetition = .repeated, .num_children = 1 }, a }, .label = .map, .expected = "null [] [1 2]" },
        .{ .nodes = &.{ .{ .name = "list", .repetition = .repeated, .num_children = 1 }, as }, .expected = "null [{[]}] [{[1 2]} {[3]}]" },
        .{ .nodes = &.{ .{ .name = "array", .repetition = .repeated, .num_children = 1, .converted_type = .list }, as }, .expected = "null [[]] [[1 2] [3]]" },
    };
    for (cases) |case| {
        const outer = [_]Element{ .{ .name = "schema", .num_children = 1 }, .{ .name = "xs", .repetition = .optional, .num_children = 1, .converted_type = case.label } };
        const schema = try std.mem.concat(gpa, Element, &.{ &outer, case.nodes });
        defer gpa.free(schema);
        const last = case.nodes[case.nodes.len - 1];
        const deep = case.nodes.len > 1 and last.repetition == .repeated;
        var leaves: [2]ColumnChunk = undefined;
        for (&leaves) |*leaf| leaf.* = if (deep)
            try leafOf(i32, .int32, .{ .def = 3, .rep = 2, .element = 3 }, &.{ 0, 2, 3, 3, 3 }, &.{ 0, 0, 0, 2, 1 }, &.{ 1, 2, 3 })
        else
            try leafOf(i32, .int32, .{ .def = 2, .rep = 1, .element = 2 }, &.{ 0, 1, 2, 2 }, &.{ 0, 0, 0, 1 }, &.{ 1, 2 });
        defer freeAll(&leaves);
        try expectRows(schema, leaves[0..@max(1, case.nodes[0].num_children)], 0, 3, &.{case.expected});
    }
}

test "[unit] - [record]: a label that zparq does not know leaves the converted type beside it in force" {
    var schema = list_schema;
    var text = [_]metadata.SchemaNode{ .{ .name = "schema", .num_children = 1 }, .{ .name = "t", .physical_type = .byte_array, .repetition = .required } };
    for ([_]bool{ false, true }) |known| {
        schema[1].logical_type = .{ .unrecognized = 99 };
        schema[1].converted_type = if (known) .list else null;
        text[1].logical_type = .{ .unrecognized = 99 };
        text[1].converted_type = if (known) .utf8 else null;
        for ([_][]const metadata.SchemaNode{ &schema, &text }, [_][]const u8{ if (known) "+l" else "+s", if (known) "u" else "z" }) |nodes, format| {
            var plan = try Plan.init(gpa, nodes, 1, .{});
            defer plan.deinit();
            try std.testing.expectEqualStrings(format, plan.root.children[0].format);
        }
        const number: metadata.SchemaNode = .{ .name = "n", .physical_type = .int32, .logical_type = .{ .unrecognized = 99 }, .converted_type = if (known) .uint_32 else null };
        try std.testing.expectEqual(known, isUnsigned(number));
    }
}

test "[unit] - [record]: a struct takes its nulls from the validity of a leaf without levels, past a block of entries" {
    const rows = 70;
    var id_levels: [rows]u16 = @splat(1);
    var list_levels: [rows]u16 = @splat(2);
    for ([_]usize{ 0, 63, 64, 69 }) |row| {
        id_levels[row] = 0;
        list_levels[row] = 0;
    }
    var leaves = [_]ColumnChunk{
        try leafOf(i32, .int32, .{ .def = 1 }, &id_levels, &.{}, &@as([rows - 4]i32, @splat(8))),
        try leafOf(i32, .int32, .{ .def = 4, .rep = 1, .element = 3 }, &list_levels, &@as([rows]u16, @splat(0)), &.{}),
    };
    defer freeAll(&leaves);
    try expectRows(&group_and_list_schema, &leaves, 62, 66, &.{"{8 []} null null {8 []}"});
    try expectRows(&group_and_list_schema, &leaves, 68, 70, &.{"{8 []} null"});
}

test "[failure] - [record]: refuses a null struct one of whose leaves holds a value, in a field and in a list" {
    const group_schema = [_]metadata.SchemaNode{ .{ .name = "schema", .num_children = 1 }, .{ .name = "group", .repetition = .optional, .num_children = 2 } } ++ struct_list_schema[4..].*;
    var fields = [_]ColumnChunk{
        try leafOf(i32, .int32, .{ .def = 2 }, &.{ 0, 2, 1 }, &.{}, &.{2}),
        try leafOf(i32, .int32, .{ .def = 2 }, &.{ 2, 2, 1 }, &.{}, &.{ 5, 6 }),
    };
    defer freeAll(&fields);
    try expectFailure(error.InvalidMetadata, &group_schema, &fields);
    const in_struct: Shape = .{ .def = 4, .rep = 1, .element = 2 };
    var elements = [_]ColumnChunk{
        try leafOf(i32, .int32, in_struct, &.{ 0, 4, 2, 1, 3 }, &.{ 0, 0, 1, 0, 0 }, &.{1}),
        try leafOf(i32, .int32, in_struct, &.{ 0, 4, 3, 1, 4 }, &.{ 0, 0, 1, 0, 0 }, &.{ 2, 5 }),
    };
    defer freeAll(&elements);
    try expectFailure(error.InvalidMetadata, &struct_list_schema, &elements);
}

test "[edge] - [record]: a plan gives back its memory at every number of columns" {
    var schema: [200]metadata.SchemaNode = @splat(.{ .name = "value", .physical_type = .int32, .repetition = .required });
    for (1..schema.len) |columns| {
        schema[0] = .{ .name = "schema", .num_children = @intCast(columns) };
        var plan = try Plan.init(gpa, schema[0 .. columns + 1], columns, .{});
        plan.deinit();
    }
}

test "[failure] - [record]: an array survives every allocation failure" {
    var leaves = try flatLeaves();
    defer freeAll(&leaves);
    const steps = struct {
        fn run(allocator: std.mem.Allocator, batches: []ColumnChunk) !void {
            var plan = try Plan.init(allocator, &flat_schema, batches.len, .{});
            defer plan.deinit();
            for (plan.columns, batches) |*window, *batch| window.* = windowOf(batch, 1, 4);
            var array = try assemble(allocator, &plan, 3, null, &.{});
            array.release.?(&array);
        }
    };
    try std.testing.checkAllAllocationFailures(gpa, steps.run, .{&leaves});
}
