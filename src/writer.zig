//! Writes primitive PLAIN Parquet pages to a caller-owned synchronous sink.
//!
//! Columns arrive in schema order. Each append borrows its input only for the
//! call and emits bounded pages, optionally combining small appends. Footer metadata grows with row
//! groups. finish writes the footer and flushes; deinit only frees memory.

const std = @import("std");
const builtin = @import("builtin");
const metadata = @import("metadata.zig");
const stream = @import("stream.zig");
const batch_mod = @import("batch.zig");
const bits = @import("bits.zig");

pub const BufferedWriter = @import("buffered_writer.zig").BufferedWriter;
pub const BufferedOptions = @import("buffered_writer.zig").Options;
pub const BufferedError = @import("buffered_writer.zig").Error;

pub const Field = struct {
    name: []const u8,
    physical_type: metadata.PhysicalType,
    type_length: u32 = 0,
    nullable: bool = true,
    /// Annotates BYTE_ARRAY as UTF-8. Input bytes must be valid UTF-8.
    utf8: bool = false,
};

pub const Options = struct {
    compression: metadata.Codec = .uncompressed,
    /// Combines small appends into bounded pages, trading one extra value copy
    /// and retained page storage for fewer page headers and compressor resets.
    coalesce_pages: bool = false,
    max_page_rows: usize = 8192,
    max_page_bytes: usize = 1024 * 1024,
    max_row_groups: usize = 65_536,
    max_footer_bytes: usize = 64 * 1024 * 1024,
    checksums: bool = true,
};

pub const Error = std.Io.Writer.Error || error{
    OutOfMemory,
    InvalidSchema,
    InvalidBatch,
    InvalidState,
    RowCountMismatch,
    UnsupportedType,
    UnsupportedCompression,
    UnsupportedNesting,
    PageTooLarge,
    MetadataTooLarge,
};

const Chunk = struct { offset: u64, size: u64, raw_size: u64, values: u64 };
const Group = struct { rows: u64, bytes: u64 };

pub const Writer = struct {
    allocator: std.mem.Allocator,
    sink: *std.Io.Writer,
    fields: []const Field,
    schema: ?[]const metadata.SchemaNode = null,
    leaves: ?[]const metadata.Column = null,
    schema_arena: ?std.heap.ArenaAllocator = null,
    options: Options,
    position: u64 = 4,
    chunks: std.ArrayList(Chunk) = .empty,
    groups: std.ArrayList(Group) = .empty,
    payload: std.Io.Writer.Allocating,
    header: std.Io.Writer.Allocating,
    compressed: std.Io.Writer.Allocating,
    compressor: ?*std.compress.flate.Compress = null,
    window: std.ArrayList(u8) = .empty,
    column_raw: u64 = 0,
    group_raw: u64 = 0,
    pending: batch_mod.Batch = .{},
    pending_bytes: usize = 0,
    state: enum { ready, group, failed, finished } = .ready,
    group_rows: u64 = 0,
    column_rows: u64 = 0,
    column_values: u64 = 0,
    column_start: u64 = 4,
    group_start: u64 = 4,
    column: usize = 0,

    /// Borrows fields, their names, and sink until deinit. A successful init
    /// writes the leading magic. Failure may leave a partial destination.
    pub fn init(allocator: std.mem.Allocator, sink: *std.Io.Writer, fields: []const Field, options: Options) Error!Writer {
        if (options.compression != .uncompressed and options.compression != .gzip) return error.UnsupportedCompression;
        if (fields.len == 0 or fields.len > std.math.maxInt(i32) or options.max_page_rows == 0 or options.max_page_rows > std.math.maxInt(i32) or options.max_page_bytes < 8 or options.max_page_bytes > std.math.maxInt(i32)) return error.InvalidSchema;
        for (fields, 0..) |field, i| {
            if (field.name.len == 0 or field.name.len > std.math.maxInt(i32)) return error.InvalidSchema;
            for (fields[0..i]) |other| if (std.mem.eql(u8, field.name, other.name)) return error.InvalidSchema;
            switch (field.physical_type) {
                .boolean, .int32, .int64, .float, .double, .int96, .byte_array => {},
                .fixed_len_byte_array => if (field.type_length == 0 or field.type_length > std.math.maxInt(i32)) return error.InvalidSchema,
                else => return error.UnsupportedType,
            }
            if (field.utf8 and field.physical_type != .byte_array) return error.InvalidSchema;
        }
        try sink.writeAll("PAR1");
        return .{ .allocator = allocator, .sink = sink, .fields = fields, .options = options, .payload = .init(allocator), .header = .init(allocator), .compressed = .init(allocator) };
    }

    pub fn deinit(writer: *Writer) void {
        writer.chunks.deinit(writer.allocator);
        writer.groups.deinit(writer.allocator);
        writer.payload.deinit();
        writer.header.deinit();
        writer.compressed.deinit();
        writer.window.deinit(writer.allocator);
        if (writer.compressor) |compressor| writer.allocator.destroy(compressor);
        writer.pending.deinit(writer.allocator);
        if (writer.schema_arena) |*arena| arena.deinit();
        writer.* = undefined;
    }

    /// Borrows a flattened Parquet schema and its names until deinit. Leaf
    /// batches arrive in schema order through appendLeaf; levels carry nesting.
    pub fn initSchema(allocator: std.mem.Allocator, sink: *std.Io.Writer, schema: []const metadata.SchemaNode, options: Options) Error!Writer {
        if (schema.len == 0 or !schema[0].isGroup()) return error.InvalidSchema;
        for (schema) |node| if (node.logical_type) |annotation| switch (annotation) {
            .string, .map, .list, .date, .unknown, .float16, .uuid, .decimal, .integer, .time, .timestamp => {},
            else => return error.UnsupportedType,
        };
        var arena = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();
        const leaves = metadata.buildColumns(arena.allocator(), schema, .{}) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else error.InvalidSchema;
        const fields = try arena.allocator().alloc(Field, leaves.len);
        for (fields, leaves) |*field, leaf| field.* = .{ .name = leaf.path[leaf.path.len - 1], .physical_type = leaf.physical_type, .type_length = @intCast(@max(0, leaf.type_length)), .nullable = leaf.max_definition_level > 0 };
        // Leaf names can repeat under different parents; validate flat init
        // with unique temporary names, then retain the actual schema paths.
        const names = try arena.allocator().alloc(Field, leaves.len);
        for (names, fields, 0..) |*field, actual, i| {
            field.* = actual;
            field.name = try std.fmt.allocPrint(arena.allocator(), "{d}", .{i});
        }
        var writer = try init(allocator, sink, names, options);
        writer.fields = fields;
        writer.schema = schema;
        writer.leaves = leaves;
        writer.schema_arena = arena;
        return writer;
    }

    /// Starts one row group. Every column must receive exactly rows values.
    pub fn beginRowGroup(writer: *Writer, rows: u64) Error!void {
        if (writer.state != .ready) return error.InvalidState;
        if (rows == 0 or rows > std.math.maxInt(i64)) return error.RowCountMismatch;
        if (writer.groups.items.len >= writer.options.max_row_groups) return error.MetadataTooLarge;
        const needed = std.math.add(usize, writer.chunks.items.len, writer.fields.len) catch return error.MetadataTooLarge;
        const bytes = std.math.mul(usize, needed, @sizeOf(Chunk)) catch return error.MetadataTooLarge;
        if (bytes > writer.options.max_footer_bytes) return error.MetadataTooLarge;
        try writer.chunks.ensureTotalCapacityPrecise(writer.allocator, needed);
        try writer.groups.ensureTotalCapacityPrecise(writer.allocator, writer.groups.items.len + 1);
        writer.group_rows = rows;
        writer.group_raw = 0;
        writer.column_raw = 0;
        writer.column_rows = 0;
        writer.column_values = 0;
        writer.column = 0;
        writer.group_start = writer.position;
        writer.column_start = writer.position;
        writer.state = .group;
    }

    /// Appends rows to the current column, splitting pages by rows and bytes.
    /// Validation before emission leaves the writer usable. Any error after
    /// emission starts leaves it failed; no footer may then be written.
    pub fn appendColumn(writer: *Writer, view: stream.View) Error!void {
        if (writer.state != .group) return error.InvalidState;
        const batch = view.batch;
        const field = writer.fields[writer.column];
        if (writer.leaves) |leaves| {
            if (leaves[writer.column].max_repetition_level != 0 or leaves[writer.column].max_definition_level != batch.max_definition_level) return error.UnsupportedNesting;
        }
        if (batch.max_repetition_level != 0 or batch.max_definition_level > 1) return error.UnsupportedNesting;
        if (batch.layout != .spaced or batch.physical_type != field.physical_type or view.offset > batch.value_count or view.len > batch.value_count - view.offset) return error.InvalidBatch;
        if (field.physical_type == .fixed_len_byte_array and field.type_length != batch.type_length) return error.InvalidBatch;
        if (view.len > writer.group_rows - writer.column_rows) return error.RowCountMismatch;
        if (!field.nullable and view.nullCount() != 0) return error.InvalidBatch;
        if (field.utf8) for (0..view.len) |i| {
            if (!view.isNull(i) and !std.unicode.utf8ValidateSlice(view.byteArray(i))) return error.InvalidBatch;
        };
        errdefer writer.state = .failed;
        if (writer.options.coalesce_pages) {
            try writer.appendBuffered(view, field);
            writer.column_values += view.len;
            return;
        }
        var start: usize = 0;
        while (start < view.len) {
            var count = @min(view.len - start, writer.options.max_page_rows);
            // One byte per optional definition is a conservative encoding bound.
            var bytes: usize = if (field.nullable) 9 else 0;
            var accepted: usize = 0;
            for (0..count) |i| {
                const row = start + i;
                const value_bytes: usize = if (view.isNull(row)) 0 else switch (field.physical_type) {
                    .boolean => 1,
                    .int32, .float => 4,
                    .int64, .double => 8,
                    .int96 => 12,
                    .fixed_len_byte_array => field.type_length,
                    .byte_array => std.math.add(usize, view.byteArray(row).len, 4) catch return error.PageTooLarge,
                    else => return error.UnsupportedType,
                };
                const next_bytes = std.math.add(usize, bytes, value_bytes + @intFromBool(field.nullable)) catch return error.PageTooLarge;
                if (next_bytes > writer.options.max_page_bytes) break;
                bytes = next_bytes;
                accepted += 1;
            }
            count = accepted;
            if (count == 0) return error.PageTooLarge;
            try writer.writePage(.{ .batch = batch, .offset = view.offset + start, .len = count }, field, bytes);
            start += count;
            writer.column_rows += count;
        }
        writer.column_values += view.len;
    }

    /// Appends complete root records of the current leaf. A batch must be spaced
    /// and carry the schema's levels. Pages may split a repeated record; the
    /// next append still starts at a root-record boundary.
    pub fn appendLeaf(writer: *Writer, batch: *const batch_mod.Batch) Error!void {
        if (writer.state != .group) return error.InvalidState;
        const leaves = writer.leaves orelse return error.InvalidSchema;
        const leaf = leaves[writer.column];
        if (batch.layout != .spaced or batch.physical_type != leaf.physical_type or batch.max_definition_level != leaf.max_definition_level or batch.max_repetition_level != leaf.max_repetition_level or batch.element_definition_level != leaf.element_definition_level) return error.InvalidBatch;
        if (batch.physical_type == .fixed_len_byte_array and batch.type_length != leaf.type_length) return error.InvalidBatch;
        if (batch.rowCount() > writer.group_rows - writer.column_rows) return error.RowCountMismatch;
        if (batch.len == 0) return;
        if (leaf.max_repetition_level > 0 and (batch.rep_levels.items.len != batch.len or batch.rep_levels.items[0] != 0)) return error.InvalidBatch;
        if ((leaf.max_definition_level > 1 or leaf.max_repetition_level > 0) and batch.def_levels.items.len != batch.len) return error.InvalidBatch;
        const node = writer.schema.?[leaf.node];
        const utf8 = if (node.logical_type) |annotation| annotation == .string else node.converted_type == .utf8;
        if (utf8) {
            if (batch.physical_type != .byte_array) return error.InvalidSchema;
            for (0..batch.value_count) |i| if (!batch.isNull(i) and !std.unicode.utf8ValidateSlice(batch.byteArray(i))) return error.InvalidBatch;
        }
        errdefer writer.state = .failed;
        var entry: usize = 0;
        var slot: usize = 0;
        while (entry < batch.len) {
            const first = entry;
            const first_slot = slot;
            var cost: usize = 8;
            while (entry < batch.len and entry - first < writer.options.max_page_rows) {
                const definition: u16 = if (batch.definitionLevels()) |levels| levels[entry] else if (leaf.max_definition_level == 0) 0 else @intFromBool(!batch.isNull(slot));
                if (definition > leaf.max_definition_level or (leaf.max_repetition_level > 0 and batch.rep_levels.items[entry] > leaf.max_repetition_level)) return error.InvalidBatch;
                const has_slot = definition >= leaf.element_definition_level;
                const present = definition == leaf.max_definition_level;
                if (has_slot and slot >= batch.value_count) return error.InvalidBatch;
                const width: usize = if (!present) 0 else switch (batch.physical_type) {
                    .boolean => 1,
                    .int32, .float => 4,
                    .int64, .double => 8,
                    .int96 => 12,
                    .fixed_len_byte_array => batch.type_length,
                    .byte_array => batch.byteArray(slot).len + 4,
                    else => return error.UnsupportedType,
                };
                const next = std.math.add(usize, cost, width + 6) catch return error.PageTooLarge;
                if (next > writer.options.max_page_bytes) break;
                cost = next;
                slot += @intFromBool(has_slot);
                entry += 1;
            }
            if (entry == first) return error.PageTooLarge;
            try writer.payload.ensureTotalCapacityPrecise(cost);
            writer.payload.clearRetainingCapacity();
            try writer.header.ensureTotalCapacityPrecise(128);
            const out = &writer.payload.writer;
            if (leaf.max_repetition_level > 0) try writeLevels(out, batch.rep_levels.items[first..entry], leaf.max_repetition_level);
            if (leaf.max_definition_level > 0) {
                const width: usize = if (leaf.max_definition_level > 255) 2 else 1;
                try out.writeInt(u32, @intCast((entry - first) * (1 + width)), .little);
                var current_slot = first_slot;
                for (first..entry) |i| {
                    const definition: u16 = if (batch.definitionLevels()) |levels| levels[i] else @intFromBool(!batch.isNull(current_slot));
                    try out.writeByte(2);
                    try out.writeByte(@truncate(definition));
                    if (width == 2) try out.writeByte(@intCast(definition >> 8));
                    current_slot += @intFromBool(definition >= leaf.element_definition_level);
                }
            }
            var current_slot = first_slot;
            var boolean_byte: u8 = 0;
            var boolean_count: u4 = 0;
            for (first..entry) |i| {
                const definition: u16 = if (batch.definitionLevels()) |levels| levels[i] else if (leaf.max_definition_level == 0) 0 else @intFromBool(!batch.isNull(current_slot));
                if (definition == leaf.max_definition_level) switch (batch.physical_type) {
                    .boolean => {
                        if (batch.boolean(current_slot)) boolean_byte |= @as(u8, 1) << @intCast(boolean_count);
                        boolean_count += 1;
                        if (boolean_count == 8) {
                            try out.writeByte(boolean_byte);
                            boolean_byte = 0;
                            boolean_count = 0;
                        }
                    },
                    .byte_array => {
                        const bytes = batch.byteArray(current_slot);
                        try out.writeInt(u32, @intCast(bytes.len), .little);
                        try out.writeAll(bytes);
                    },
                    else => {
                        const width: usize = switch (batch.physical_type) {
                            .int32, .float => 4,
                            .int64, .double => 8,
                            .int96 => 12,
                            .fixed_len_byte_array => batch.type_length,
                            else => unreachable,
                        };
                        try out.writeAll(batch.value_bytes.items[current_slot * width ..][0..width]);
                    },
                };
                current_slot += @intFromBool(definition >= leaf.element_definition_level);
            }
            if (boolean_count != 0) try out.writeByte(boolean_byte);
            try writer.emitPage(entry - first);
        }
        if (slot != batch.value_count) return error.InvalidBatch;
        writer.column_rows += batch.rowCount();
        writer.column_values += batch.len;
    }

    /// Ends the current column; ending the last column commits its row group.
    pub fn endColumn(writer: *Writer) Error!void {
        if (writer.state != .group) return error.InvalidState;
        if (writer.column_rows != writer.group_rows) return error.RowCountMismatch;
        errdefer writer.state = .failed;
        try writer.flushPending(writer.fields[writer.column]);
        writer.chunks.appendAssumeCapacity(.{ .offset = writer.column_start, .size = writer.position - writer.column_start, .raw_size = writer.column_raw, .values = writer.column_values });
        writer.group_raw += writer.column_raw;
        writer.column_raw = 0;
        writer.column += 1;
        writer.column_start = writer.position;
        writer.column_rows = 0;
        writer.column_values = 0;
        if (writer.column == writer.fields.len) {
            writer.groups.appendAssumeCapacity(.{ .rows = writer.group_rows, .bytes = writer.group_raw });
            writer.state = .ready;
        }
    }

    fn appendBuffered(writer: *Writer, view: stream.View, field: Field) Error!void {
        const pending = &writer.pending;
        const allocator = writer.allocator;
        const width: usize = switch (field.physical_type) {
            .int32, .float => 4,
            .int64, .double => 8,
            .int96 => 12,
            .fixed_len_byte_array => field.type_length,
            .boolean => 1,
            .byte_array => 0,
            else => return error.UnsupportedType,
        };
        for (0..view.len) |i| {
            const absent = view.isNull(i);
            const length: usize = if (field.physical_type == .byte_array) (if (absent) 4 else view.byteArray(i).len + 4) else width;
            const cost = length + @intFromBool(field.nullable);
            const initial: usize = if (field.nullable) 9 else 0;
            if (cost > writer.options.max_page_bytes -| initial) return error.PageTooLarge;
            if (pending.len == writer.options.max_page_rows or (pending.len != 0 and cost > writer.options.max_page_bytes - writer.pending_bytes)) try writer.flushPending(field);
            if (pending.len == 0) {
                pending.physical_type = field.physical_type;
                pending.type_length = field.type_length;
                pending.max_definition_level = @intFromBool(field.nullable);
                writer.pending_bytes = initial;
                if (field.physical_type == .byte_array) try pending.offsets.append(allocator, 0);
            }
            const index = pending.len;
            if (index % 8 == 0) try pending.validity_bits.append(allocator, 0);
            bits.set(pending.validity_bits.items, index, !absent);
            if (field.physical_type == .byte_array) {
                if (!absent) try pending.bytes.appendSlice(allocator, view.byteArray(i));
                try pending.offsets.append(allocator, @intCast(pending.bytes.items.len));
            } else if (field.physical_type == .boolean) {
                if (index % 8 == 0) try pending.value_bytes.append(allocator, 0);
                bits.set(pending.value_bytes.items, index, !absent and view.boolean(i));
            } else {
                const bytes = view.batch.value_bytes.items[(view.offset + i) * width ..][0..width];
                try pending.value_bytes.appendSlice(allocator, bytes);
            }
            pending.len += 1;
            pending.value_count += 1;
            pending.row_count += 1;
            pending.null_slots += @intFromBool(absent);
            pending.null_count = pending.null_slots;
            writer.pending_bytes += cost;
            writer.column_rows += 1;
        }
    }

    fn flushPending(writer: *Writer, field: Field) Error!void {
        const pending = &writer.pending;
        if (pending.len == 0) return;
        try writer.writePage(.{ .batch = pending, .offset = 0, .len = pending.len }, field, writer.pending_bytes);
        pending.len = 0;
        pending.value_count = 0;
        pending.row_count = 0;
        pending.null_slots = 0;
        pending.null_count = 0;
        pending.validity_bits.clearRetainingCapacity();
        pending.value_bytes.clearRetainingCapacity();
        pending.bytes.clearRetainingCapacity();
        pending.offsets.clearRetainingCapacity();
        writer.pending_bytes = 0;
    }

    /// Writes one row group from aligned borrowed column views.
    pub fn writeBatch(writer: *Writer, columns: []const stream.View) Error!void {
        if (writer.state != .ready) return error.InvalidState;
        if (columns.len != writer.fields.len) return error.InvalidBatch;
        for (columns) |column| if (column.len != columns[0].len) return error.RowCountMismatch;
        if (columns[0].len == 0) return;
        try writer.beginRowGroup(columns[0].len);
        errdefer writer.state = .failed;
        for (columns) |column| {
            try writer.appendColumn(column);
            try writer.endColumn();
        }
    }

    /// Finalizes and flushes once. An unfinished row group cannot be finalized.
    pub fn finish(writer: *Writer) Error!void {
        if (writer.state != .ready) return error.InvalidState;
        errdefer writer.state = .failed;
        var schema_bytes: usize = 128;
        var group_bytes: usize = 64;
        for (writer.fields) |field| {
            schema_bytes = std.math.add(usize, schema_bytes, field.name.len + 64) catch return error.MetadataTooLarge;
            group_bytes = std.math.add(usize, group_bytes, field.name.len + 128) catch return error.MetadataTooLarge;
        }
        if (writer.schema) |schema| for (schema) |node| {
            schema_bytes = std.math.add(usize, schema_bytes, node.name.len + 128) catch return error.MetadataTooLarge;
        };
        if (writer.leaves) |leaves| for (leaves) |leaf| {
            for (leaf.path) |name| group_bytes = std.math.add(usize, group_bytes, name.len + 16) catch return error.MetadataTooLarge;
        };
        const groups_bytes = std.math.mul(usize, group_bytes, writer.groups.items.len) catch return error.MetadataTooLarge;
        const footer_capacity = std.math.add(usize, schema_bytes, groups_bytes) catch return error.MetadataTooLarge;
        if (footer_capacity > writer.options.max_footer_bytes) return error.MetadataTooLarge;
        try writer.header.ensureTotalCapacityPrecise(footer_capacity);
        writer.header.clearRetainingCapacity();
        var compact: Compact = .{ .out = &writer.header.writer };
        try compact.integer(1, 1);
        try compact.field(2, 9);
        if (writer.schema) |schema| {
            try compact.list(schema.len, 12);
            for (schema) |node| try compact.schemaNode(node);
        } else {
            try compact.list(writer.fields.len + 1, 12);
            try compact.binary(4, "schema");
            try compact.integer(5, @intCast(writer.fields.len));
            try compact.stop();
            for (writer.fields) |field| {
                try compact.integer(1, @intFromEnum(field.physical_type));
                if (field.physical_type == .fixed_len_byte_array) try compact.integer(2, @intCast(field.type_length));
                try compact.integer(3, @intFromBool(field.nullable));
                try compact.binary(4, field.name);
                if (field.utf8) try compact.integer(6, 0);
                try compact.stop();
            }
        }
        var rows: u64 = 0;
        for (writer.groups.items) |group| rows = std.math.add(u64, rows, group.rows) catch return error.MetadataTooLarge;
        if (rows > std.math.maxInt(i64)) return error.MetadataTooLarge;
        try compact.long(3, @intCast(rows));
        try compact.field(4, 9);
        try compact.list(writer.groups.items.len, 12);
        for (writer.groups.items, 0..) |group, g| {
            try compact.field(1, 9);
            try compact.list(writer.fields.len, 12);
            for (writer.fields, writer.chunks.items[g * writer.fields.len ..][0..writer.fields.len], 0..) |field, chunk, column| {
                try compact.long(2, @intCast(chunk.offset));
                try compact.field(3, 12);
                try compact.integer(1, @intFromEnum(field.physical_type));
                try compact.field(2, 9);
                try compact.list(2, 5);
                try compact.signed(0);
                try compact.signed(3);
                try compact.field(3, 9);
                const path = if (writer.leaves) |leaves| leaves[column].path else &.{field.name};
                try compact.list(path.len, 8);
                for (path) |name| try compact.string(name);
                try compact.integer(4, @intFromEnum(writer.options.compression));
                try compact.long(5, @intCast(chunk.values));
                try compact.long(6, @intCast(chunk.raw_size));
                try compact.long(7, @intCast(chunk.size));
                try compact.long(9, @intCast(chunk.offset));
                try compact.stop();
                try compact.stop();
            }
            try compact.long(2, @intCast(group.bytes));
            try compact.long(3, @intCast(group.rows));
            try compact.stop();
            if (writer.header.written().len > writer.options.max_footer_bytes) return error.MetadataTooLarge;
        }
        try compact.binary(6, "zarrow");
        try compact.stop();
        const footer = writer.header.written();
        if (footer.len > writer.options.max_footer_bytes or footer.len > std.math.maxInt(u32)) return error.MetadataTooLarge;
        try writer.sink.writeAll(footer);
        var tail: [8]u8 = undefined;
        std.mem.writeInt(u32, tail[0..4], @intCast(footer.len), .little);
        @memcpy(tail[4..], "PAR1");
        try writer.sink.writeAll(&tail);
        try writer.sink.flush();
        writer.state = .finished;
    }

    fn writePage(writer: *Writer, view: stream.View, field: Field, capacity: usize) Error!void {
        try writer.payload.ensureTotalCapacityPrecise(capacity);
        try writer.header.ensureTotalCapacityPrecise(128);
        writer.payload.clearRetainingCapacity();
        const out = &writer.payload.writer;
        if (field.nullable) {
            var level_header: [9]u8 = undefined;
            var level_writer = std.Io.Writer.fixed(&level_header);
            var compact: Compact = .{ .out = &level_writer };
            const groups = (view.len + 7) / 8;
            try compact.unsigned((groups << 1) | 1);
            const encoded_header = level_writer.buffered();
            var length: [4]u8 = undefined;
            std.mem.writeInt(u32, &length, @intCast(encoded_header.len + groups), .little);
            try out.writeAll(&length);
            try out.writeAll(encoded_header);
            for (0..groups) |group| {
                var byte: u8 = 0;
                for (0..@min(8, view.len - group * 8)) |i| {
                    if (!view.isNull(group * 8 + i)) byte |= @as(u8, 1) << @intCast(i);
                }
                try out.writeByte(byte);
            }
        }
        var boolean_byte: u8 = 0;
        var boolean_bits: u4 = 0;
        const bulk = builtin.cpu.arch.endian() == .little and view.nullCount() == 0 and field.physical_type != .boolean and field.physical_type != .byte_array;
        if (bulk) {
            const width: usize = switch (field.physical_type) {
                .int32, .float => 4,
                .int64, .double => 8,
                .int96 => 12,
                .fixed_len_byte_array => field.type_length,
                else => unreachable,
            };
            try out.writeAll(view.batch.value_bytes.items[view.offset * width ..][0 .. view.len * width]);
        } else for (0..view.len) |i| {
            if (view.isNull(i)) continue;
            var number: [8]u8 = undefined;
            switch (field.physical_type) {
                .boolean => {
                    if (view.boolean(i)) boolean_byte |= @as(u8, 1) << @intCast(boolean_bits);
                    boolean_bits += 1;
                    if (boolean_bits == 8) {
                        try out.writeByte(boolean_byte);
                        boolean_byte = 0;
                        boolean_bits = 0;
                    }
                },
                .int32, .float => {
                    const value: u32 = if (field.physical_type == .int32) @bitCast((view.values(i32) catch return error.InvalidBatch)[i]) else @bitCast((view.values(f32) catch return error.InvalidBatch)[i]);
                    std.mem.writeInt(u32, number[0..4], value, .little);
                    try out.writeAll(number[0..4]);
                },
                .int64, .double => {
                    const value: u64 = if (field.physical_type == .int64) @bitCast((view.values(i64) catch return error.InvalidBatch)[i]) else @bitCast((view.values(f64) catch return error.InvalidBatch)[i]);
                    std.mem.writeInt(u64, &number, value, .little);
                    try out.writeAll(&number);
                },
                .int96 => try out.writeAll(&(view.values([12]u8) catch return error.InvalidBatch)[i]),
                .byte_array => {
                    const bytes = view.byteArray(i);
                    if (bytes.len > std.math.maxInt(i32)) return error.PageTooLarge;
                    std.mem.writeInt(u32, number[0..4], @intCast(bytes.len), .little);
                    try out.writeAll(number[0..4]);
                    try out.writeAll(bytes);
                },
                .fixed_len_byte_array => try out.writeAll(view.byteArray(i)),
                else => return error.UnsupportedType,
            }
        }
        if (boolean_bits > 0) try out.writeByte(boolean_byte);
        try writer.emitPage(view.len);
    }

    fn emitPage(writer: *Writer, entries: usize) Error!void {
        const payload = writer.payload.written();
        if (payload.len > writer.options.max_page_bytes) return error.PageTooLarge;
        const stored = if (writer.options.compression == .gzip) blk: {
            try writer.compressed.ensureTotalCapacityPrecise(payload.len + payload.len / 8 + 1024);
            writer.compressed.clearRetainingCapacity();
            try writer.window.resize(writer.allocator, std.compress.flate.max_window_len);
            if (writer.compressor == null) writer.compressor = try writer.allocator.create(std.compress.flate.Compress);
            const compressor = writer.compressor.?;
            compressor.* = try .init(&writer.compressed.writer, writer.window.items, .gzip, .fastest);
            try compressor.writer.writeAll(payload);
            try compressor.finish();
            break :blk writer.compressed.written();
        } else payload;
        if (stored.len > std.math.maxInt(i32)) return error.PageTooLarge;
        writer.header.clearRetainingCapacity();
        var compact: Compact = .{ .out = &writer.header.writer };
        try compact.integer(1, 0);
        try compact.integer(2, @intCast(payload.len));
        try compact.integer(3, @intCast(stored.len));
        if (writer.options.checksums) try compact.integer(4, @as(i32, @bitCast(std.hash.Crc32.hash(stored))));
        try compact.field(5, 12);
        try compact.integer(1, @intCast(entries));
        try compact.integer(2, 0);
        try compact.integer(3, 3);
        try compact.integer(4, 3);
        try compact.stop();
        try compact.stop();
        const header = writer.header.written();
        const next = std.math.add(u64, writer.position, header.len + stored.len) catch return error.MetadataTooLarge;
        if (next > std.math.maxInt(i64)) return error.MetadataTooLarge;
        writer.column_raw = std.math.add(u64, writer.column_raw, header.len + payload.len) catch return error.MetadataTooLarge;
        if (writer.column_raw > std.math.maxInt(i64) - writer.group_raw) return error.MetadataTooLarge;
        try writer.sink.writeAll(header);
        try writer.sink.writeAll(stored);
        writer.position = next;
    }
};

fn writeLevels(out: *std.Io.Writer, levels: []const u16, maximum: u16) Error!void {
    const width: usize = if (maximum > 255) 2 else 1;
    try out.writeInt(u32, @intCast(levels.len * (1 + width)), .little);
    for (levels) |level| {
        try out.writeByte(2);
        try out.writeByte(@truncate(level));
        if (width == 2) try out.writeByte(@intCast(level >> 8));
    }
}

const Compact = struct {
    out: *std.Io.Writer,

    fn schemaNode(c: *Compact, node: metadata.SchemaNode) Error!void {
        if (node.physical_type) |physical| try c.integer(1, @intFromEnum(physical));
        if (node.type_length) |length| try c.integer(2, length);
        if (node.repetition) |repetition| try c.integer(3, @intFromEnum(repetition));
        try c.binary(4, node.name);
        if (node.isGroup()) try c.integer(5, @intCast(node.num_children));
        if (node.converted_type) |converted| try c.integer(6, @intFromEnum(converted));
        if (node.scale) |scale| try c.integer(7, scale);
        if (node.precision) |precision| try c.integer(8, precision);
        if (node.field_id) |id| try c.integer(9, id);
        if (node.logical_type) |logical_type| {
            try c.field(10, 12);
            switch (logical_type) {
                .string, .map, .list, .date, .unknown, .float16, .uuid => {
                    const id: i16 = switch (logical_type) {
                        .string => 1,
                        .map => 2,
                        .list => 3,
                        .date => 6,
                        .unknown => 11,
                        .uuid => 14,
                        .float16 => 15,
                        else => unreachable,
                    };
                    try c.field(id, 12);
                    try c.stop();
                },
                .decimal => |decimal| {
                    try c.field(5, 12);
                    try c.integer(1, decimal.scale);
                    try c.integer(2, decimal.precision);
                    try c.stop();
                },
                .integer => |integer_value| {
                    try c.field(10, 12);
                    try c.field(1, 3);
                    try c.out.writeByte(integer_value.bit_width);
                    try c.field(2, if (integer_value.signed) 1 else 2);
                    try c.stop();
                },
                .time, .timestamp => |time| {
                    try c.field(if (logical_type == .time) 7 else 8, 12);
                    try c.field(1, if (time.adjusted_to_utc) 1 else 2);
                    try c.field(2, 12);
                    try c.field(switch (time.unit) {
                        .millis => 1,
                        .micros => 2,
                        .nanos => 3,
                    }, 12);
                    try c.stop();
                    try c.stop();
                    try c.stop();
                },
                else => return error.UnsupportedType,
            }
            try c.stop();
        }
        try c.stop();
    }

    fn unsigned(c: *Compact, value: u64) std.Io.Writer.Error!void {
        var rest = value;
        while (rest >= 128) : (rest >>= 7) try c.out.writeByte(@as(u8, @truncate(rest)) | 0x80);
        try c.out.writeByte(@intCast(rest));
    }
    fn signed(c: *Compact, value: i64) std.Io.Writer.Error!void {
        try c.unsigned(@as(u64, @bitCast(value << 1)) ^ @as(u64, @bitCast(value >> 63)));
    }
    fn field(c: *Compact, id: i16, kind: u8) std.Io.Writer.Error!void {
        try c.out.writeByte(kind);
        try c.signed(id);
    }
    fn integer(c: *Compact, id: i16, value: i32) std.Io.Writer.Error!void {
        try c.field(id, 5);
        try c.signed(value);
    }
    fn long(c: *Compact, id: i16, value: i64) std.Io.Writer.Error!void {
        try c.field(id, 6);
        try c.signed(value);
    }
    fn string(c: *Compact, value: []const u8) std.Io.Writer.Error!void {
        try c.unsigned(value.len);
        try c.out.writeAll(value);
    }
    fn binary(c: *Compact, id: i16, value: []const u8) std.Io.Writer.Error!void {
        try c.field(id, 8);
        try c.string(value);
    }
    fn list(c: *Compact, length: usize, kind: u8) std.Io.Writer.Error!void {
        if (length < 15) try c.out.writeByte((@as(u8, @intCast(length)) << 4) | kind) else {
            try c.out.writeByte(0xf0 | kind);
            try c.unsigned(length);
        }
    }
    fn stop(c: *Compact) std.Io.Writer.Error!void {
        try c.out.writeByte(0);
    }
};
