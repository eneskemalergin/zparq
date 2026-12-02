//! Incremental flat-leaf reads with reusable page storage.
//!
//! A cursor borrows its Reader and source until deinit. Returned views expire
//! on the next call to next or deinit. Memory grows with the largest page and
//! dictionary, not the row group; configured limits reject oversized pages.

const std = @import("std");
const batch_mod = @import("batch.zig");
const bits = @import("bits.zig");
const page_reader = @import("page_reader.zig");
const reader_mod = @import("reader.zig");

const PageReader = page_reader.PageReader;

/// The decode budget of a cursor when `ColumnCursorOptions.max_decode_bytes` is null.
pub const default_cursor_decode_bytes: usize = 64 * 1024 * 1024;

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

pub const Error = reader_mod.ReadError || error{ InvalidOptions, UnsupportedNesting, OutputTooLarge, HeaderTooLarge, CursorFailed };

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
    batch: *const batch_mod.ColumnChunk,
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
        if (entries == 0) return .{ .offsets = &batch_mod.empty_dictionary_offsets, .bytes = &.{} };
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
    pub fn copy(view: ColumnView, allocator: std.mem.Allocator) error{ OutOfMemory, UnsupportedPhysicalType }!batch_mod.ColumnChunk {
        const source = view.batch;
        var result: batch_mod.ColumnChunk = .{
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
    pub fn init(reader: *const reader_mod.Reader, row_group: usize, column_index: usize, options: ColumnCursorOptions) Error!ColumnCursor {
        var result = try initLeaf(reader, row_group, column_index, options);
        errdefer result.deinit();
        if (result.pages.column.max_repetition_level != 0) return error.UnsupportedNesting;
        return result;
    }

    fn initLeaf(reader: *const reader_mod.Reader, row_group: usize, column_index: usize, options: ColumnCursorOptions) Error!ColumnCursor {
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
    pub fn select(cursor: *ColumnCursor, group: usize, column: usize) Error!void {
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
    pub fn next(cursor: *ColumnCursor) Error!?ColumnView {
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

    fn readPage(cursor: *ColumnCursor) Error!void {
        try cursor.pages.readWindow(.{
            .max_stored_page_bytes = cursor.options.max_stored_page_bytes,
            .max_header_bytes = cursor.options.max_header_bytes,
            .max_decode_bytes = cursor.options.max_decode_bytes orelse default_cursor_decode_bytes,
        }, cursor.options.max_rows);
        cursor.offset = 0;
    }
};

test "[failure] - [column cursor]: a page window cut short fails in the header or the payload" {
    // The window end is private state, so the cut is set on the cursor. Through
    // the public path a chunk can shorten the window only by its padding.
    const gpa = std.testing.allocator;
    const writer = @import("writer.zig");
    const values = [_]i64{ 1, 2, 3 };
    var batch: batch_mod.ColumnChunk = .{ .physical_type = .int64, .len = values.len, .value_count = values.len, .row_count = values.len };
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
    const metadata = @import("metadata.zig");
    var batch: batch_mod.ColumnChunk = .{ .physical_type = compat.enumFromInt(metadata.PhysicalType, 42), .len = 1, .value_count = 1, .row_count = 1 };
    defer batch.deinit(gpa);
    try batch.value_bytes.appendSlice(gpa, &.{ 1, 2, 3, 4 });
    const view: ColumnView = .{ .batch = &batch, .offset = 0, .len = 1 };
    const copied: error{ OutOfMemory, UnsupportedPhysicalType }!batch_mod.ColumnChunk = view.copy(gpa);
    try std.testing.expectError(error.UnsupportedPhysicalType, copied);
}
