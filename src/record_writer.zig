//! Writes Arrow struct rows as Parquet row groups with bounded buffering.
//!
//! The rows are split into the leaves of the file's Parquet schema, and each leaf's go into
//! its open column chunk at once (`chunk_writer.zig`). Flat rows are taken from the Arrow
//! arrays where they lie. Nested ones are shredded a block at a time, into levels and values.
//! So nothing waits but the encoded and compressed pages of the open row group, which must
//! follow each other column by column; those of the first column wait for its dictionary only.
//! A group ends on a root record boundary, when it is full by rows or by logical bytes. Input
//! arrays are borrowed for the call only.

const std = @import("std");
const arrow = @import("arrow.zig");
const batch_mod = @import("batch.zig");
const chunk_writer = @import("chunk_writer.zig");
const writer_mod = @import("writer.zig");

pub const RecordWriterOptions = struct {
    writer: writer_mod.WriterOptions = .{},
    /// Root records in one row group.
    max_group_rows: usize = 1 << 20,
    /// Conservative logical bytes of one row group: level entries, values,
    /// byte-array offsets, and one validity byte per nullable slot. The writer
    /// holds the group's encoded pages instead, which are usually much smaller.
    max_group_bytes: usize = 64 * 1024 * 1024,
};

pub const WriteError = writer_mod.WriteError || arrow.Error || error{ GroupTooLarge, InvalidOptions, StreamFailed };

/// Rows of a flat leaf that are converted at a time when Arrow has another form for them.
const converted_rows = 8192;

pub const RecordWriter = struct {
    allocator: std.mem.Allocator,
    records: arrow.Records,
    writer: writer_mod.Writer,
    /// The open row group.
    group: chunk_writer.OpenGroup,
    /// One block of nested rows on its way into the group, split into the leaves: those that
    /// have levels of their own (`arrow.Records.nested`) in `entries`, the flat ones in `leaves`.
    /// Flat rows that lie in the Arrow array as they are needed stay there, in `lent`.
    leaves: []batch_mod.ColumnChunk,
    lent: []?batch_mod.FlatRows,
    entries: []batch_mod.LeafEntries,
    lanes: std.ArrayList(arrow.LaneBuffers) = .empty,
    /// Rows are shredded in blocks of up to `block_rows`, which grows and shrinks with the
    /// length of the lists. False shreds them one by one; both write the same file.
    by_block: bool = true,
    block_rows: usize = arrow.block_rows,
    /// Flat rows that Arrow stores in another form.
    converted: batch_mod.ColumnChunk = .{},
    options: RecordWriterOptions,
    /// Logical bytes of the open group.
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
        for (leaves, records.columns) |*leaf, column| leaf.* = .{ .physical_type = column.physical_type, .type_length = @intCast(column.type_length), .max_definition_level = column.max_definition_level };
        const lent = try allocator.alloc(?batch_mod.FlatRows, leaves.len);
        errdefer allocator.free(lent);
        @memset(lent, null);
        const entries = try allocator.alloc(batch_mod.LeafEntries, leaves.len);
        errdefer allocator.free(entries);
        @memset(entries, .{});
        const group: chunk_writer.OpenGroup = try .init(&writer.output, writer.columns);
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
    pub fn writeArray(self: *RecordWriter, array: *const arrow.Array) WriteError!void {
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

    /// Ends the open row group early and writes what is left of it. The
    /// buffers keep their capacity for the next group.
    pub fn flush(self: *RecordWriter) WriteError!void {
        if (self.state != .open) return error.InvalidState;
        if (self.group.rows == 0) return;
        errdefer self.state = .failed;
        try self.group.finish(&self.writer.output);
        self.bytes = 0;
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

    /// Adds the rows of a flat struct array a run at a time: each run is the
    /// longest that fits the open group, so the groups end where `addRow`
    /// would end them.
    fn addFlat(self: *RecordWriter, array: *const arrow.Array) WriteError!void {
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
    fn addBlock(self: *RecordWriter, array: *const arrow.Array, row: usize, count: usize) WriteError!enum { done, too_large, by_row } {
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

    fn addRow(self: *RecordWriter, array: *const arrow.Array, row: usize) WriteError!void {
        defer self.clearBlock();
        const cost = try self.records.shredRow(self.allocator, self.leaves, self.entries, array, row);
        if (self.group.rows == self.options.max_group_rows or cost > self.options.max_group_bytes - self.bytes) try self.flush();
        if (cost > self.options.max_group_bytes) return error.GroupTooLarge;
        try self.addShredded(1, cost);
    }

    /// Adds the shredded rows to the open group.
    fn addShredded(self: *RecordWriter, rows: usize, cost: usize) WriteError!void {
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
