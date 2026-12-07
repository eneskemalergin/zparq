//! Combines small batches of flat columns into bounded row groups. The rows of a batch go into
//! the group's open column chunks at once (`chunk_writer.zig`), so input is borrowed only
//! during the call, and what waits for the end of a group is its encoded pages. finish
//! remains fallible. The wrapper owns its inner writer. Callers keep stored options
//! unchanged and operate through the wrapper's methods.

const std = @import("std");
const chunk_writer = @import("chunk_writer.zig");
const stream = @import("stream.zig");
const utf8 = @import("utf8.zig");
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
    /// The open row group.
    group: chunk_writer.OpenGroup,
    options: BufferedWriterOptions,
    logical_bytes: usize,
    base_bytes: usize,
    state: enum { open, failed, finished } = .open,

    /// Borrows fields, names, and sink until deinit. Uses the same primitive
    /// schema as Writer.init; nested or dense input is rejected by append.
    pub fn init(allocator: std.mem.Allocator, sink: *std.Io.Writer, fields: []const writer_mod.Field, options: BufferedWriterOptions) WriteError!BufferedWriter {
        if (options.max_group_rows == 0 or options.max_group_rows > std.math.maxInt(u32) or options.max_group_bytes == 0 or options.max_group_bytes > std.math.maxInt(u32)) return error.InvalidSchema;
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
        if (minimum == 0 or base >= options.max_group_bytes or minimum > options.max_group_bytes - base) return error.InvalidSchema;
        var writer = try writer_mod.Writer.init(allocator, sink, fields, options.writer);
        errdefer writer.deinit();
        const group: chunk_writer.OpenGroup = try .init(&writer.output, writer.columns);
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
    pub fn writeBatch(buffered: *BufferedWriter, views: []const stream.ColumnView) WriteError!void {
        if (buffered.state != .open) return error.InvalidState;
        if (views.len != buffered.group.chunks.len) return error.InvalidBatch;
        const rows = views[0].len;
        for (views, buffered.writer.fields) |view, field| {
            const batch = view.batch;
            if (view.len != rows) return error.RowCountMismatch;
            if (batch.max_repetition_level != 0 or batch.max_definition_level > 1) return error.UnsupportedNesting;
            if (batch.layout != .spaced or batch.physical_type != field.physical_type or view.offset > batch.value_count or view.len > batch.value_count - view.offset) return error.InvalidBatch;
            if (field.physical_type == .fixed_len_byte_array and field.type_length != batch.type_length) return error.InvalidBatch;
            if (!writer_mod.holdsCounts(batch)) return error.InvalidBatch;
            if (!field.nullable and view.nullCount() != 0) return error.InvalidBatch;
            if (field.utf8) for (0..rows) |i| {
                if (!view.isNull(i) and !utf8.isValid(view.byteArray(i))) return error.InvalidBatch;
            };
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
    fn fitRows(buffered: *const BufferedWriter, views: []const stream.ColumnView, from: usize, most: usize) WriteError!struct { rows: usize, bytes: usize } {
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
    pub fn setKeyValue(buffered: *BufferedWriter, key: []const u8, value: ?[]const u8) WriteError!void {
        if (buffered.state != .open) return error.InvalidState;
        try buffered.writer.setKeyValue(key, value);
    }

    /// Ends the open group, if it has rows, and writes what is left of it.
    pub fn flush(buffered: *BufferedWriter) WriteError!void {
        if (buffered.state != .open) return error.InvalidState;
        if (buffered.group.rows == 0) return;
        errdefer buffered.state = .failed;
        try buffered.group.finish(&buffered.writer.output);
        buffered.logical_bytes = buffered.base_bytes;
    }

    pub fn finish(buffered: *BufferedWriter) WriteError!void {
        if (buffered.state != .open) return error.InvalidState;
        errdefer buffered.state = .failed;
        try buffered.flush();
        try buffered.writer.finish();
        buffered.state = .finished;
    }
};
