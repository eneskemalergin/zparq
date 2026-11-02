//! Incremental flat-leaf reads with reusable page storage.
//!
//! A cursor borrows its Reader and source until deinit. Returned views expire
//! on the next call to next or deinit. Memory grows with the largest page and
//! dictionary, not the row group; configured limits reject oversized pages.

const std = @import("std");
const batch_mod = @import("batch.zig");
const bits = @import("bits.zig");
const decode = @import("decode.zig");
const metadata = @import("metadata.zig");
const page = @import("page.zig");
const reader_mod = @import("reader.zig");

pub const Options = struct {
    max_rows: usize = 65_536,
    /// Logical output bytes, including validity and offsets, per returned view.
    max_output_bytes: usize = 8 * 1024 * 1024,
    max_stored_page_bytes: usize = 64 * 1024 * 1024,
    /// Live requested page-output and decode scratch bytes, including capacity.
    /// Excludes stored-page/header buffers, reader metadata, and caller input.
    max_decode_bytes: usize = 64 * 1024 * 1024,
    max_header_bytes: usize = 64 * 1024,
};

pub const Error = reader_mod.ReadError || error{ InvalidOptions, UnsupportedNesting, OutputTooLarge, HeaderTooLarge, CursorFailed };

/// Borrowed row range of a spaced flat leaf. Storage belongs to the cursor.
pub const View = struct {
    batch: *const batch_mod.Batch,
    offset: usize,
    len: usize,

    pub fn isNull(view: View, index: usize) bool {
        std.debug.assert(index < view.len);
        return view.batch.isNull(view.offset + index);
    }

    pub fn values(view: View, comptime T: type) error{TypeMismatch}![]const T {
        return (try view.batch.values(T))[view.offset..][0..view.len];
    }

    pub fn boolean(view: View, index: usize) bool {
        std.debug.assert(index < view.len);
        return view.batch.boolean(view.offset + index);
    }

    pub fn byteArray(view: View, index: usize) []const u8 {
        std.debug.assert(index < view.len);
        return view.batch.byteArray(view.offset + index);
    }

    pub fn nullCount(view: View) usize {
        const validity = view.batch.validity() orelse return 0;
        return view.len - bits.count(validity, view.offset, view.len);
    }

    pub fn countTrue(view: View) usize {
        return bits.count(view.batch.booleanBitmap(), view.offset, view.len);
    }

    /// Copies this view into independent storage, released with Batch.deinit.
    pub fn copy(view: View, allocator: std.mem.Allocator) error{OutOfMemory}!batch_mod.Batch {
        const source = view.batch;
        var result: batch_mod.Batch = .{
            .physical_type = source.physical_type,
            .type_length = source.type_length,
            .max_definition_level = source.max_definition_level,
            .layout = .spaced,
            .len = view.len,
            .value_count = view.len,
            .row_count = view.len,
            .null_count = view.nullCount(),
            .null_slots = view.nullCount(),
        };
        errdefer result.deinit(allocator);
        if (result.null_slots != 0) {
            try result.validity_bits.resize(allocator, (view.len + 7) / 8);
            @memset(result.validity_bits.items, 0);
            bits.copy(result.validity_bits.items, 0, source.validity_bits.items, view.offset, view.len);
        }
        if (source.physical_type == .byte_array) {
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
            const width: usize = switch (source.physical_type) {
                .int32, .float => 4,
                .int64, .double => 8,
                .int96 => 12,
                .fixed_len_byte_array => source.type_length,
                else => unreachable,
            };
            try result.value_bytes.appendSlice(allocator, source.value_bytes.items[view.offset * width ..][0 .. view.len * width]);
        }
        if (source.max_definition_level > 1) try result.def_levels.appendSlice(allocator, source.def_levels.items[view.offset..][0..view.len]);
        return result;
    }
};

pub const ColumnCursor = struct {
    reader: *const reader_mod.Reader,
    column: metadata.Column,
    compression: metadata.Codec,
    options: Options,
    pos: u64,
    start: u64,
    end: u64,
    remaining: u64,
    total: u64,
    scratch: decode.Scratch = .{},
    batch: batch_mod.Batch = .{},
    stored: std.ArrayList(u8) = .empty,
    header_bytes: std.ArrayList(u8) = .empty,
    offset: usize = 0,
    seen_dictionary: bool = false,
    seen_data: bool = false,
    failed: bool = false,

    /// Allocations use the reader's allocator. Reader and input must outlive
    /// the cursor. Separate cursors own independent scratch and may coexist.
    pub fn init(reader: *const reader_mod.Reader, row_group: usize, column_index: usize, options: Options) Error!ColumnCursor {
        const result = try initLeaf(reader, row_group, column_index, options);
        if (result.column.max_repetition_level != 0) return error.UnsupportedNesting;
        return result;
    }

    fn initLeaf(reader: *const reader_mod.Reader, row_group: usize, column_index: usize, options: Options) Error!ColumnCursor {
        if (options.max_rows == 0 or options.max_output_bytes == 0 or options.max_header_bytes == 0) return error.InvalidOptions;
        if (row_group >= reader.metadata.row_groups.len) return error.RowGroupOutOfRange;
        if (column_index >= reader.metadata.columns.len) return error.ColumnOutOfRange;
        const group = reader.metadata.row_groups[row_group];
        const column = reader.metadata.columns[column_index];
        const chunk = group.columns[column_index];
        if (chunk.encrypted) return error.Encrypted;
        if (!chunk.has_metadata or chunk.physical_type != column.physical_type) return error.InvalidMetadata;
        if (chunk.file_path != null) return error.ExternalColumnChunk;
        if (group.num_rows < 0 or chunk.num_values < 0 or (column.max_repetition_level == 0 and chunk.num_values != group.num_rows) or chunk.total_compressed_size < 0 or chunk.data_page_offset < 0) return error.InvalidMetadata;
        if (chunk.total_compressed_size > reader.options.max_chunk_bytes) return error.ChunkTooLarge;
        var start: u64 = @intCast(chunk.data_page_offset);
        if (chunk.dictionary_page_offset) |dictionary| {
            if (dictionary > 0 and dictionary < chunk.data_page_offset) start = @intCast(dictionary);
        }
        const size: u64 = switch (reader.source) {
            .buffer => |bytes| bytes.len,
            .file => |file| file.size,
        };
        const data_end = size - 8 - reader.footer_len;
        const declared = std.math.add(u64, start, @intCast(chunk.total_compressed_size)) catch return error.InvalidMetadata;
        if (start > data_end or declared > data_end) return error.InvalidMetadata;
        return .{
            .reader = reader,
            .column = column,
            .compression = chunk.codec,
            .options = options,
            .pos = start,
            .start = start,
            .end = @min(data_end, declared +| 100, start +| reader.options.max_chunk_bytes),
            .remaining = @intCast(chunk.num_values),
            .total = @intCast(chunk.num_values),
        };
    }

    /// Restarts the same immutable column chunk, retaining all page buffers.
    /// Invalidates outstanding views and clears a previous failure.
    pub fn rewind(cursor: *ColumnCursor) void {
        cursor.pos = cursor.start;
        cursor.remaining = cursor.total;
        cursor.offset = 0;
        cursor.batch.value_count = 0;
        cursor.batch.len = 0;
        cursor.scratch.dict_count = 0;
        cursor.seen_data = false;
        cursor.seen_dictionary = false;
        cursor.failed = false;
    }

    /// Selects another flat leaf on the same reader, retaining page buffers.
    /// On validation failure the previous selection and views are unchanged.
    pub fn select(cursor: *ColumnCursor, group: usize, column: usize) Error!void {
        var replacement = try init(cursor.reader, group, column, cursor.options);
        replacement.scratch = cursor.scratch;
        replacement.batch = cursor.batch;
        replacement.stored = cursor.stored;
        replacement.header_bytes = cursor.header_bytes;
        cursor.* = replacement;
        cursor.rewind();
    }

    pub fn deinit(cursor: *ColumnCursor) void {
        const allocator = cursor.reader.gpa;
        cursor.scratch.deinit(allocator);
        cursor.batch.deinit(allocator);
        cursor.stored.deinit(allocator);
        cursor.header_bytes.deinit(allocator);
        cursor.* = undefined;
    }

    /// Returns at most max_rows and max_output_bytes without copying values.
    /// A single oversized value returns OutputTooLarge. After any error the
    /// cursor must be destroyed; successfully returned earlier views were valid.
    pub fn next(cursor: *ColumnCursor) Error!?View {
        if (cursor.failed) return error.CursorFailed;
        errdefer cursor.failed = true;
        while (cursor.offset == cursor.batch.valueCount()) {
            if (cursor.remaining == 0) return null;
            try cursor.readPage();
        }
        const available = @min(cursor.options.max_rows, cursor.batch.valueCount() - cursor.offset);
        var count = available;
        const budget = cursor.options.max_output_bytes;
        const batch = &cursor.batch;
        const width: usize = switch (batch.physical_type) {
            .boolean => 0,
            .int32, .float => 4,
            .int64, .double => 8,
            .int96 => 12,
            .fixed_len_byte_array => batch.type_length,
            .byte_array => 0,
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
        const result: View = .{ .batch = batch, .offset = cursor.offset, .len = count };
        cursor.offset += count;
        return result;
    }

    fn readAt(cursor: *ColumnCursor, destination: []u8, offset: u64) Error!void {
        switch (cursor.reader.source) {
            .buffer => |bytes| @memcpy(destination, bytes[@intCast(offset)..][0..destination.len]),
            .file => |file| if (try file.file.readPositionalAll(file.io, destination, offset) != destination.len) return error.Truncated,
        }
    }

    fn readPage(cursor: *ColumnCursor) Error!void {
        const allocator = cursor.reader.gpa;
        if (cursor.pos == cursor.end) return error.Truncated;
        const limit: usize = @intCast(@min(cursor.end - cursor.pos, cursor.options.max_header_bytes));
        var size: usize = @min(limit, 128);
        const parsed = while (true) {
            try cursor.header_bytes.ensureTotalCapacityPrecise(allocator, size);
            cursor.header_bytes.items.len = size;
            try cursor.readAt(cursor.header_bytes.items, cursor.pos);
            const result = page.parseHeader(cursor.header_bytes.items) catch |err| {
                if (err != error.InvalidThrift or size == limit) return if (size == cursor.options.max_header_bytes) error.HeaderTooLarge else err;
                size = @min(limit, size *| 2);
                continue;
            };
            break result;
        };
        const header = parsed.header;
        if (header.compressed_size > cursor.options.max_stored_page_bytes or header.uncompressed_size > cursor.reader.options.max_page_bytes) return error.PageTooLarge;
        cursor.pos += parsed.len;
        if (header.compressed_size > cursor.end - cursor.pos) return error.Truncated;
        const payload: []const u8 = switch (cursor.reader.source) {
            .buffer => |bytes| bytes[@intCast(cursor.pos)..][0..header.compressed_size],
            .file => blk: {
                try cursor.stored.ensureTotalCapacityPrecise(allocator, header.compressed_size);
                cursor.stored.items.len = header.compressed_size;
                try cursor.readAt(cursor.stored.items, cursor.pos);
                break :blk cursor.stored.items;
            },
        };
        cursor.pos += payload.len;
        const count: u64 = switch (header.page_type) {
            .data_page => header.data.?.num_values,
            .data_page_v2 => header.data_v2.?.num_values,
            else => 0,
        };
        if (count > cursor.remaining) return error.InvalidMetadata;
        if (header.page_type == .dictionary_page) {
            if (cursor.seen_dictionary or cursor.seen_data) return error.CorruptPage;
            cursor.seen_dictionary = true;
        }
        if (header.page_type == .data_page or header.page_type == .data_page_v2) cursor.seen_data = true;
        try decode.decodePage(allocator, &cursor.scratch, cursor.column, cursor.compression, .{ .header = header, .payload = payload, .offset = 0 }, .{
            .verify_checksums = cursor.reader.options.verify_checksums,
            .max_page_bytes = cursor.reader.options.max_page_bytes,
            .max_decode_bytes = @min(cursor.reader.options.max_decode_bytes, cursor.options.max_decode_bytes),
        }, &cursor.batch);
        cursor.remaining -= count;
        cursor.offset = 0;
    }
};

/// Returns one complete root record of a leaf, including repeated entries that
/// cross pages. The borrowed Batch expires on next, rewind, or deinit. Output
/// has its own logical-byte limit; page/decode limits still apply separately.
pub const RowCursor = struct {
    pages: ColumnCursor,
    output: batch_mod.Batch = .{},
    entry: usize = 0,
    slot: usize = 0,
    rows: u64 = 0,
    expected_rows: u64,
    output_bytes: usize = 0,
    failed: bool = false,

    pub fn init(reader: *const reader_mod.Reader, group: usize, column: usize, options: Options) Error!RowCursor {
        const pages = try ColumnCursor.initLeaf(reader, group, column, options);
        return .{ .pages = pages, .expected_rows = @intCast(reader.metadata.row_groups[group].num_rows) };
    }

    pub fn deinit(cursor: *RowCursor) void {
        cursor.output.deinit(cursor.pages.reader.gpa);
        cursor.pages.deinit();
        cursor.* = undefined;
    }

    pub fn rewind(cursor: *RowCursor) void {
        cursor.pages.rewind();
        cursor.entry = 0;
        cursor.slot = 0;
        cursor.rows = 0;
        cursor.failed = false;
    }

    fn available(cursor: *RowCursor) Error!bool {
        while (cursor.entry == cursor.pages.batch.len) {
            if (cursor.pages.remaining == 0) return false;
            try cursor.pages.readPage();
            cursor.entry = 0;
            cursor.slot = 0;
        }
        return true;
    }

    pub fn next(cursor: *RowCursor) Error!?*const batch_mod.Batch {
        if (cursor.failed) return error.CursorFailed;
        errdefer cursor.failed = true;
        if (!try cursor.available()) {
            if (cursor.rows != cursor.expected_rows) return error.InvalidMetadata;
            return null;
        }
        const source = &cursor.pages.batch;
        if (source.max_repetition_level != 0 and source.rep_levels.items[cursor.entry] != 0) return error.CorruptPage;
        if (cursor.rows == cursor.expected_rows) return error.InvalidMetadata;
        const output = &cursor.output;
        inline for (.{ "validity_bits", "value_bytes", "offsets", "bytes", "def_levels", "rep_levels" }) |name| @field(output, name).clearRetainingCapacity();
        output.physical_type = source.physical_type;
        output.type_length = source.type_length;
        output.max_definition_level = source.max_definition_level;
        output.max_repetition_level = source.max_repetition_level;
        output.element_definition_level = source.element_definition_level;
        output.layout = .spaced;
        output.len = 0;
        output.value_count = 0;
        output.null_count = 0;
        output.null_slots = 0;
        output.row_count = 1;
        cursor.output_bytes = 0;
        if (output.physical_type == .byte_array) {
            if (cursor.pages.options.max_output_bytes < 4) return error.OutputTooLarge;
            try output.offsets.append(cursor.pages.reader.gpa, 0);
            cursor.output_bytes = 4;
        }
        while (true) {
            try cursor.appendEntry();
            if (!try cursor.available()) break;
            if (source.max_repetition_level == 0 or source.rep_levels.items[cursor.entry] == 0) break;
        }
        cursor.rows += 1;
        return output;
    }

    fn appendEntry(cursor: *RowCursor) Error!void {
        const source = &cursor.pages.batch;
        const out = &cursor.output;
        const allocator = cursor.pages.reader.gpa;
        const definition: u16 = if (source.definitionLevels()) |levels| levels[cursor.entry] else if (source.max_definition_level == 0) 0 else @intFromBool(!source.isNull(cursor.slot));
        const has_slot = definition >= source.element_definition_level;
        const present = definition == source.max_definition_level;
        const width: usize = switch (source.physical_type) {
            .boolean => 1,
            .int32, .float => 4,
            .int64, .double => 8,
            .int96 => 12,
            .fixed_len_byte_array => source.type_length,
            .byte_array => if (has_slot) source.byteArray(cursor.slot).len + 4 else 0,
            else => return error.UnsupportedPhysicalType,
        };
        const cost = std.math.add(usize, 4, if (has_slot) width + 1 else 0) catch return error.OutputTooLarge;
        if (cost > cursor.pages.options.max_output_bytes -| cursor.output_bytes) return error.OutputTooLarge;
        cursor.output_bytes += cost;
        if (source.max_definition_level > 1 or source.max_repetition_level != 0) try out.def_levels.append(allocator, definition);
        if (source.max_repetition_level != 0) try out.rep_levels.append(allocator, source.rep_levels.items[cursor.entry]);
        out.len += 1;
        out.null_count += @intFromBool(!present);
        if (has_slot) {
            const index = out.value_count;
            if (index % 8 == 0) try out.validity_bits.append(allocator, 0);
            bits.set(out.validity_bits.items, index, present);
            if (source.physical_type == .byte_array) {
                if (out.offsets.items.len == 0) try out.offsets.append(allocator, 0);
                try out.bytes.appendSlice(allocator, source.byteArray(cursor.slot));
                try out.offsets.append(allocator, std.math.cast(u32, out.bytes.items.len) orelse return error.OutputTooLarge);
            } else if (source.physical_type == .boolean) {
                if (index % 8 == 0) try out.value_bytes.append(allocator, 0);
                bits.set(out.value_bytes.items, index, source.boolean(cursor.slot));
            } else try out.value_bytes.appendSlice(allocator, source.value_bytes.items[cursor.slot * width ..][0..width]);
            out.value_count += 1;
            out.null_slots += @intFromBool(!present);
            cursor.slot += 1;
        }
        cursor.entry += 1;
    }
};
