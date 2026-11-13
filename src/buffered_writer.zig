//! Accumulates aligned primitive batches into bounded logical row groups.
//! Input is borrowed only during append. Retained capacity and encoder buffers
//! are separate from the logical group-byte limit; finish remains fallible.
//! The wrapper owns its inner writer and buffers. Callers keep stored options
//! unchanged and operate through the wrapper's methods.

const std = @import("std");
const batch_mod = @import("batch.zig");
const bits = @import("bits.zig");
const stream = @import("stream.zig");
const writer_mod = @import("writer.zig");

pub const BufferedWriterOptions = struct {
    max_group_rows: usize = 65_536,
    /// Conservative logical bytes: fixed values, variable payloads and offsets,
    /// plus one validity byte per cell. This is not an allocation or RSS limit.
    max_group_bytes: usize = 64 * 1024 * 1024,
    writer: writer_mod.WriterOptions = .{},
};

pub const WriteError = writer_mod.WriteError || error{GroupTooLarge};

pub const BufferedWriter = struct {
    writer: writer_mod.Writer,
    columns: []batch_mod.ColumnChunk,
    options: BufferedWriterOptions,
    rows: usize = 0,
    logical_bytes: usize = 0,
    base_bytes: usize = 0,
    reserve_rows: usize,
    reserved: bool = false,
    state: enum { open, failed, finished } = .open,

    /// Borrows fields, names, and sink until deinit. Uses the same primitive
    /// schema as Writer.init; nested or dense input is rejected by append.
    pub fn init(allocator: std.mem.Allocator, sink: *std.Io.Writer, fields: []const writer_mod.Field, options: BufferedWriterOptions) WriteError!BufferedWriter {
        if (options.max_group_rows == 0 or options.max_group_rows > std.math.maxInt(u32) or options.max_group_bytes == 0 or options.max_group_bytes > std.math.maxInt(u32)) return error.InvalidSchema;
        var minimum: usize = 0;
        var base: usize = 0;
        for (fields) |field| {
            const width: usize = switch (field.physical_type) {
                .boolean => 1,
                .int32, .float => 4,
                .int64, .double => 8,
                .int96 => 12,
                .fixed_len_byte_array => field.type_length,
                .byte_array => 4,
                else => return error.UnsupportedType,
            };
            minimum = std.math.add(usize, minimum, width + 1) catch return error.InvalidSchema;
            if (field.physical_type == .byte_array) base = std.math.add(usize, base, 4) catch return error.InvalidSchema;
        }
        if (minimum == 0 or base >= options.max_group_bytes) return error.InvalidSchema;
        const reserve_rows = @min(options.max_group_rows, (options.max_group_bytes - base) / minimum);
        if (reserve_rows == 0) return error.InvalidSchema;
        const columns = try allocator.alloc(batch_mod.ColumnChunk, fields.len);
        errdefer allocator.free(columns);
        @memset(columns, .{});
        const writer = try writer_mod.Writer.init(allocator, sink, fields, options.writer);
        for (columns, fields) |*column, field| {
            column.physical_type = field.physical_type;
            column.type_length = field.type_length;
            column.max_definition_level = @intFromBool(field.nullable);
        }
        return .{ .writer = writer, .columns = columns, .options = options, .base_bytes = base, .logical_bytes = base, .reserve_rows = reserve_rows };
    }

    pub fn deinit(buffered: *BufferedWriter) void {
        const allocator = buffered.writer.allocator;
        for (buffered.columns) |*column| column.deinit(allocator);
        allocator.free(buffered.columns);
        buffered.writer.deinit();
        buffered.* = undefined;
    }

    /// Writes aligned column views, splitting groups by rows and logical bytes.
    /// Shape, required-null, and UTF-8 rejection leave existing buffered rows
    /// intact. Allocation, oversized-row, and emission errors poison the writer.
    pub fn writeBatch(buffered: *BufferedWriter, views: []const stream.ColumnView) WriteError!void {
        if (buffered.state != .open) return error.InvalidState;
        if (views.len != buffered.columns.len) return error.InvalidBatch;
        const rows = views[0].len;
        for (views, buffered.writer.fields) |view, field| {
            const batch = view.batch;
            if (view.len != rows) return error.RowCountMismatch;
            if (batch.max_repetition_level != 0 or batch.max_definition_level > 1) return error.UnsupportedNesting;
            if (batch.layout != .spaced or batch.physical_type != field.physical_type or view.offset > batch.value_count or view.len > batch.value_count - view.offset) return error.InvalidBatch;
            if (field.physical_type == .fixed_len_byte_array and field.type_length != batch.type_length) return error.InvalidBatch;
            if (!field.nullable and view.nullCount() != 0) return error.InvalidBatch;
            if (field.utf8) for (0..rows) |i| {
                if (!view.isNull(i) and !std.unicode.utf8ValidateSlice(view.byteArray(i))) return error.InvalidBatch;
            };
        }
        if (rows == 0) return;
        errdefer buffered.state = .failed;
        try buffered.reserve();
        for (0..rows) |row| {
            var cost: usize = 0;
            for (views, buffered.writer.fields) |view, field| {
                const width: usize = switch (field.physical_type) {
                    .boolean => 1,
                    .int32, .float => 4,
                    .int64, .double => 8,
                    .int96 => 12,
                    .fixed_len_byte_array => field.type_length,
                    .byte_array => std.math.add(usize, 4, if (view.isNull(row)) 0 else view.byteArray(row).len) catch return error.GroupTooLarge,
                    else => return error.UnsupportedType,
                };
                cost = std.math.add(usize, cost, width + 1) catch return error.GroupTooLarge;
            }
            if (cost > buffered.options.max_group_bytes - buffered.base_bytes) return error.GroupTooLarge;
            if (buffered.rows == buffered.options.max_group_rows or cost > buffered.options.max_group_bytes - buffered.logical_bytes) try buffered.flush();
            for (views, buffered.columns) |view, *column| try buffered.copyRow(column, view, row);
            buffered.rows += 1;
            buffered.logical_bytes += cost;
        }
    }

    /// Emits the buffered rows as one group and retains storage for later input.
    pub fn flush(buffered: *BufferedWriter) WriteError!void {
        if (buffered.state != .open) return error.InvalidState;
        if (buffered.rows == 0) return;
        errdefer buffered.state = .failed;
        try buffered.writer.beginRowGroup(buffered.rows);
        for (buffered.columns) |*column| {
            try buffered.writer.appendColumn(.{ .batch = column, .offset = 0, .len = buffered.rows });
            try buffered.writer.endColumn();
        }
        for (buffered.columns) |*column| {
            inline for (.{ "validity_bits", "value_bytes", "offsets", "bytes" }) |name| @field(column, name).clearRetainingCapacity();
            column.len = 0;
            column.value_count = 0;
            column.row_count = 0;
            column.null_entries = 0;
            column.null_slots = 0;
        }
        buffered.rows = 0;
        buffered.logical_bytes = buffered.base_bytes;
    }

    pub fn finish(buffered: *BufferedWriter) WriteError!void {
        if (buffered.state != .open) return error.InvalidState;
        errdefer buffered.state = .failed;
        try buffered.flush();
        try buffered.writer.finish();
        buffered.state = .finished;
    }

    fn reserve(buffered: *BufferedWriter) WriteError!void {
        if (buffered.reserved) return;
        const allocator = buffered.writer.allocator;
        const count = buffered.reserve_rows;
        for (buffered.columns) |*column| {
            try column.validity_bits.ensureTotalCapacityPrecise(allocator, (count + 7) / 8);
            switch (column.physical_type) {
                .byte_array => try column.offsets.ensureTotalCapacityPrecise(allocator, count + 1),
                .boolean => try column.value_bytes.ensureTotalCapacityPrecise(allocator, (count + 7) / 8),
                else => {
                    const width: usize = switch (column.physical_type) {
                        .int32, .float => 4,
                        .int64, .double => 8,
                        .int96 => 12,
                        .fixed_len_byte_array => column.type_length,
                        else => unreachable,
                    };
                    try column.value_bytes.ensureTotalCapacityPrecise(allocator, count * width);
                },
            }
        }
        buffered.reserved = true;
    }

    fn copyRow(buffered: *BufferedWriter, column: *batch_mod.ColumnChunk, view: stream.ColumnView, row: usize) WriteError!void {
        const allocator = buffered.writer.allocator;
        const index = column.value_count;
        const absent = view.isNull(row);
        if (index % 8 == 0) column.validity_bits.appendAssumeCapacity(0);
        bits.set(column.validity_bits.items, index, !absent);
        switch (column.physical_type) {
            .byte_array => {
                if (column.offsets.items.len == 0) column.offsets.appendAssumeCapacity(0);
                if (!absent) try column.bytes.appendSlice(allocator, view.byteArray(row));
                column.offsets.appendAssumeCapacity(@intCast(column.bytes.items.len));
            },
            .boolean => {
                if (index % 8 == 0) column.value_bytes.appendAssumeCapacity(0);
                bits.set(column.value_bytes.items, index, !absent and view.boolean(row));
            },
            else => {
                const width: usize = switch (column.physical_type) {
                    .int32, .float => 4,
                    .int64, .double => 8,
                    .int96 => 12,
                    .fixed_len_byte_array => column.type_length,
                    else => unreachable,
                };
                if (absent) column.value_bytes.appendNTimesAssumeCapacity(0, width) else column.value_bytes.appendSliceAssumeCapacity(view.batch.value_bytes.items[(view.offset + row) * width ..][0..width]);
            },
        }
        column.len += 1;
        column.value_count += 1;
        column.row_count += 1;
        column.null_entries += @intFromBool(absent);
        column.null_slots = column.null_entries;
    }
};
