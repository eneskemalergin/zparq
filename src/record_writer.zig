//! Writes Arrow struct rows as Parquet row groups with bounded buffering.
//!
//! Each root record is shredded into the leaves of the file's Parquet schema.
//! A flat or BOOLEAN leaf buffers a `ColumnChunk`; any other nested leaf
//! buffers its levels and the PLAIN bytes of its values (`batch.LeafEntries`),
//! which become its pages with no second pass over the values. A row group is
//! written through `writer.Writer` when it is full, by rows or by logical bytes.
//! Until then the leaves hold its rows. With a codec they hold only the last ones:
//! the pages that the rows fill are encoded and compressed as they arrive, and wait
//! until the leaves before theirs are written. Those of the first leaf wait for its
//! dictionary only. A group ends on a root record boundary, and the writer's page limits
//! apply to each group's pages. Input arrays are borrowed for the call only.

const std = @import("std");
const arrow = @import("arrow.zig");
const batch_mod = @import("batch.zig");
const writer_mod = @import("writer.zig");

pub const RecordWriterOptions = struct {
    writer: writer_mod.WriterOptions = .{},
    /// Root records in one row group.
    max_group_rows: usize = 1 << 20,
    /// Conservative logical bytes of one row group: level entries, values,
    /// byte-array offsets, and one validity byte per nullable slot. Encoder
    /// buffers, retained capacity, and allocator overhead are not counted.
    max_group_bytes: usize = 64 * 1024 * 1024,
};

pub const WriteError = writer_mod.WriteError || arrow.Error || error{ GroupTooLarge, InvalidOptions, StreamFailed };

pub const RecordWriter = struct {
    allocator: std.mem.Allocator,
    records: arrow.Records,
    writer: writer_mod.Writer,
    /// The buffered rows of each leaf, in leaf order. A direct leaf
    /// (`arrow.Records.direct`) buffers in `entries`, the others in `leaves`;
    /// both slices have one element per leaf.
    leaves: []batch_mod.ColumnChunk,
    entries: []batch_mod.LeafEntries,
    marks: []arrow.Mark,
    /// Rows are shredded in blocks of up to `block_rows`, which grows and shrinks with the
    /// length of the lists. False shreds them one by one; both write the same file.
    by_block: bool = true,
    block_rows: usize = arrow.block_rows,
    lanes: std.ArrayList(arrow.LaneBuffers) = .empty,
    /// The chunk of each leaf in the open group, whose pages are encoded and compressed as
    /// the rows that fill them arrive. Empty when the rows wait for the end of the group.
    chunks: []writer_mod.OpenChunk = &.{},
    /// Logical bytes of the rows added since pages were last encoded, and how many of them
    /// make the next time. A column then has several pages at once, whose lookups share a
    /// dictionary in the cache.
    waiting: usize = 0,
    window_bytes: usize = 8 * 1024 * 1024,
    options: RecordWriterOptions,
    rows: usize = 0,
    bytes: usize = 0,
    state: enum { open, failed, finished } = .open,

    /// Borrows `sink` until deinit. The schema is read here: its names are
    /// copied and it may be released after this call. The writer writes the
    /// leading magic at once.
    pub fn init(allocator: std.mem.Allocator, sink: *std.Io.Writer, schema: *const arrow.Schema, options: RecordWriterOptions) WriteError!RecordWriter {
        if (options.max_group_rows == 0 or options.max_group_rows > std.math.maxInt(i64) or options.max_group_bytes == 0) return error.InvalidOptions;
        var records = try arrow.Records.init(allocator, schema);
        errdefer records.deinit();
        var writer = try writer_mod.Writer.initSchema(allocator, sink, records.nodes, options.writer);
        errdefer writer.deinit();
        const leaves = try allocator.alloc(batch_mod.ColumnChunk, records.columns.len);
        errdefer allocator.free(leaves);
        @memset(leaves, .{});
        for (leaves, records.columns) |*leaf, column| {
            leaf.physical_type = column.physical_type;
            leaf.type_length = @intCast(column.type_length);
            leaf.max_definition_level = column.max_definition_level;
            leaf.max_repetition_level = column.max_repetition_level;
            leaf.element_definition_level = column.element_definition_level;
        }
        const entries = try allocator.alloc(batch_mod.LeafEntries, leaves.len);
        errdefer allocator.free(entries);
        @memset(entries, .{});
        const marks = try allocator.alloc(arrow.Mark, leaves.len);
        errdefer allocator.free(marks);
        // Pages that are not compressed take as much memory as the rows in them.
        const ahead = options.writer.compression != .uncompressed and !options.writer.coalesce_pages;
        const chunks = try allocator.alloc(writer_mod.OpenChunk, if (ahead) leaves.len else 0);
        @memset(chunks, .{});
        return .{ .allocator = allocator, .records = records, .writer = writer, .leaves = leaves, .entries = entries, .marks = marks, .chunks = chunks, .options = options };
    }

    /// Frees the buffers and the writer. Rows not yet flushed are dropped; an
    /// unfinished file has no footer.
    pub fn deinit(self: *RecordWriter) void {
        for (self.leaves) |*leaf| leaf.deinit(self.allocator);
        for (self.entries) |*entries| entries.deinit(self.allocator);
        for (self.chunks) |*chunk| chunk.deinit(self.allocator);
        self.allocator.free(self.chunks);
        self.allocator.free(self.leaves);
        self.allocator.free(self.entries);
        self.allocator.free(self.marks);
        for (self.lanes.items) |*lanes| lanes.deinit(self.allocator);
        self.lanes.deinit(self.allocator);
        self.writer.deinit();
        self.records.deinit();
        self.* = undefined;
    }

    /// Buffers the root records of a struct array whose children are the
    /// top-level fields, in schema order. Rows are cut into groups at record
    /// boundaries. Any error fails the writer, and no further call succeeds.
    pub fn writeArray(self: *RecordWriter, array: *const arrow.Array) WriteError!void {
        if (self.state != .open) return error.InvalidState;
        errdefer self.state = .failed;
        try arrow.checkArray(&self.records, array);
        if (arrow.canShredFlat(&self.records, array)) return self.appendFlat(array);
        const total: usize = @intCast(array.length);
        var row: usize = 0;
        while (row < total) {
            const count = @min(total - row, self.block_rows, self.options.max_group_rows - self.rows);
            if (self.by_block and count > 1) switch (try self.appendBlock(array, row, count)) {
                .done => {
                    row += count;
                    try self.encodeAhead();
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
            while (row < stop) : (row += 1) try self.appendRow(array, row);
            try self.encodeAhead();
        }
    }

    /// Writes every batch of an Arrow C stream whose schema has the shape of
    /// this writer's schema. Each array is released after it is written. The
    /// stream itself is not released; the caller finishes or deinitializes
    /// this writer.
    pub fn writeStream(self: *RecordWriter, stream: *arrow.Stream) WriteError!void {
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
    pub fn setKeyValue(self: *RecordWriter, key: []const u8, value: ?[]const u8) WriteError!void {
        if (self.state != .open) return error.InvalidState;
        try self.writer.setKeyValue(key, value);
    }

    /// Writes the buffered rows as one row group, ending the group early. The
    /// buffers keep their capacity for the next group.
    pub fn flush(self: *RecordWriter) WriteError!void {
        if (self.state != .open) return error.InvalidState;
        if (self.rows == 0) return;
        errdefer self.state = .failed;
        try self.writer.beginRowGroup(self.rows);
        for (self.leaves, self.entries, self.records.columns, self.records.direct, 0..) |*leaf, *entries, column, direct, index| {
            const ahead: ?*writer_mod.OpenChunk = if (self.chunks.len > 0 and self.chunks[index].ahead) &self.chunks[index] else null;
            if (ahead) |chunk| try self.writer.resumeChunk(chunk);
            // A flat leaf has one entry per row, and its values are copied as a column.
            if (direct) {
                try self.writer.appendEntries(entries);
            } else if (column.max_definition_level <= 1 and column.max_repetition_level == 0) {
                try self.writer.appendColumn(.{ .batch = leaf, .offset = 0, .len = leaf.len });
            } else {
                try self.writer.appendLeaf(leaf);
            }
            try self.writer.endColumn();
            if (ahead) |chunk| self.writer.returnChunk(chunk);
        }
        for (self.leaves) |*leaf| leaf.clear();
        for (self.entries) |*entries| entries.clear();
        self.rows = 0;
        self.bytes = 0;
        self.waiting = 0;
    }

    /// Writes the last group and the footer, then flushes the sink. The writer
    /// cannot be used afterwards.
    pub fn finish(self: *RecordWriter) WriteError!void {
        if (self.state != .open) return error.InvalidState;
        errdefer self.state = .failed;
        try self.flush();
        try self.writer.finish();
        self.state = .finished;
    }

    /// Buffers the rows of a flat struct array a run at a time: each run is the
    /// longest that fits the open group, so the groups end where `appendRow`
    /// would end them.
    fn appendFlat(self: *RecordWriter, array: *const arrow.Array) WriteError!void {
        const total: usize = @intCast(array.length);
        var row: usize = 0;
        while (row < total) {
            const fit = try arrow.flatFit(&self.records, array, row, total - row, self.options.max_group_rows - self.rows, self.options.max_group_bytes - self.bytes);
            if (fit.count == 0) {
                if (self.rows == 0) return error.GroupTooLarge;
                try self.flush();
                continue;
            }
            const stop = row + fit.count;
            while (row < stop) {
                // Rows of about the same size as these fill the window.
                const window = if (self.chunks.len == 0) stop - row else (self.window_bytes -| self.waiting) / @max(1, fit.cost / fit.count) +| 1;
                const count = @min(stop - row, window);
                const cost = try arrow.shredFlat(&self.records, self.allocator, self.leaves, array, row, count);
                self.rows += count;
                self.bytes += cost;
                self.waiting += cost;
                row += count;
                try self.encodeAhead();
            }
        }
    }

    /// Encodes the pages that the buffered rows fill, once enough rows wait.
    fn encodeAhead(self: *RecordWriter) WriteError!void {
        if (self.chunks.len == 0 or self.waiting < self.window_bytes) return;
        self.waiting = 0;
        for (self.chunks, self.leaves, self.entries, self.records.columns, self.records.direct, 0..) |*chunk, *leaf, *entries, column, direct, index| {
            if (direct) {
                try self.writer.encodeAhead(index, chunk, .{ .entries = entries });
            } else if (column.max_definition_level <= 1 and column.max_repetition_level == 0) {
                try self.writer.encodeAhead(index, chunk, .{ .flat = leaf });
            }
        }
    }

    /// Buffers `count` rows at once. Nothing is buffered when they have too many entries for a
    /// block, and when they do not fit the open group or one has an error, which their rows
    /// find one by one.
    fn appendBlock(self: *RecordWriter, array: *const arrow.Array, row: usize, count: usize) WriteError!enum { done, too_large, by_row } {
        arrow.mark(&self.records, self.leaves, self.entries, self.marks);
        const cost = arrow.shredBlock(&self.records, self.allocator, self.leaves, self.entries, &self.lanes, array, row, count) catch |err| {
            if (err == error.OutOfMemory) return error.OutOfMemory;
            arrow.rollback(&self.records, self.leaves, self.entries, self.marks);
            return if (err == error.BlockTooLarge) .too_large else .by_row;
        };
        if (cost > self.options.max_group_bytes - self.bytes) {
            arrow.rollback(&self.records, self.leaves, self.entries, self.marks);
            return .by_row;
        }
        self.rows += count;
        self.bytes += cost;
        self.waiting += cost;
        var most: usize = 0;
        for (self.lanes.items) |lanes| most = @max(most, lanes.index.items.len);
        if (count == self.block_rows and most <= arrow.block_entries / 4) self.block_rows = @min(2 * count, arrow.block_rows);
        return .done;
    }

    fn appendRow(self: *RecordWriter, array: *const arrow.Array, row: usize) WriteError!void {
        arrow.mark(&self.records, self.leaves, self.entries, self.marks);
        var cost = try self.records.shredRow(self.allocator, self.leaves, self.entries, array, row);
        if (self.rows != 0 and (self.rows == self.options.max_group_rows or cost > self.options.max_group_bytes - self.bytes)) {
            arrow.rollback(&self.records, self.leaves, self.entries, self.marks);
            try self.flush();
            arrow.mark(&self.records, self.leaves, self.entries, self.marks);
            cost = try self.records.shredRow(self.allocator, self.leaves, self.entries, array, row);
        }
        if (cost > self.options.max_group_bytes) return error.GroupTooLarge;
        self.rows += 1;
        self.bytes += cost;
        self.waiting += cost;
    }
};
