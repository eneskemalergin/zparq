//! Writes an Arrow IPC stream from a C Data schema and the struct arrays of its
//! rows, one record batch per array.
//!
//! Each array is laid out as IPC buffers in the order the format names them:
//! fields in pre-order, and each field's validity, data, and child buffers.
//! Sliced arrays are rebased in the output: validity bits are copied when
//! their start is not a byte boundary, offsets are rebased when their base is
//! above zero, and data buffers are written in place. A dictionary is written
//! as its own dictionary batch before each record batch that uses it. A file
//! holds one dictionary per field: a batch whose dictionary equals the written
//! one writes none, and a different one is `DictionaryReplacement`. Views
//! carry their data buffers, and the C Data sizes buffer is not written.
//!
//! Buffer pointers and extents come from the producer; the writer checks counts
//! and nulls, not the contents of data buffers.

const std = @import("std");
const arrow = @import("../arrow.zig");
const bits = @import("../bits.zig");
const compression = @import("compression.zig");
const format = @import("format.zig");

pub const WriteError = error{ OutOfMemory, WriteFailed, InvalidState, InvalidArray, InvalidSchema, UnsupportedType, StreamFailed, Overflow, CompressionFailed, DictionaryReplacement };

/// The end-of-continuation marker that precedes every encapsulated message.
const continuation: u32 = 0xFFFF_FFFF;

/// The same nesting limit as the reader.
const max_depth = format.max_depth;

pub const WriterOptions = struct {
    /// The codec of every buffer of every batch, or null for none.
    compression: ?format.BodyCodec = null,
};

/// The magic that opens and closes an IPC file, padded to eight bytes at its start.
const file_magic = "ARROW1";

const Kind = enum { stream, file };

pub const StreamWriter = struct {
    allocator: std.mem.Allocator,
    sink: *std.Io.Writer,
    /// Owns the field tree, which copies every name and zone of the schema.
    arena: std.heap.ArenaAllocator,
    fields: []const format.Field,
    compression: ?format.BodyCodec,
    kind: Kind,
    /// Bytes written so far, which name the blocks of a file.
    position: u64 = 0,
    dictionary_blocks: std.ArrayList(format.Block) = .empty,
    record_blocks: std.ArrayList(format.Block) = .empty,
    /// A file holds one dictionary per id, so it keeps the uncompressed body of
    /// each id's dictionary to compare later batches' dictionaries with.
    written: std.ArrayList(Written) = .empty,
    state: enum { open, failed, finished } = .open,

    /// Borrows `sink` until `deinit`. The schema is read here, and it may be
    /// released after this call. The schema message is written at once.
    pub fn init(allocator: std.mem.Allocator, sink: *std.Io.Writer, schema: *const arrow.Schema, options: WriterOptions) WriteError!StreamWriter {
        return open(allocator, sink, schema, options, .stream);
    }

    /// The file format's writer: the same messages, bracketed by the magic and a footer.
    fn openFile(allocator: std.mem.Allocator, sink: *std.Io.Writer, schema: *const arrow.Schema, options: WriterOptions) WriteError!StreamWriter {
        return open(allocator, sink, schema, options, .file);
    }

    fn open(allocator: std.mem.Allocator, sink: *std.Io.Writer, schema: *const arrow.Schema, options: WriterOptions, kind: Kind) WriteError!StreamWriter {
        var arena = std.heap.ArenaAllocator.init(allocator);
        var next_id: i64 = 0;
        const fields = topLevelFields(arena.allocator(), schema, &next_id) catch |err| {
            arena.deinit();
            return err;
        };
        var self: StreamWriter = .{ .allocator = allocator, .sink = sink, .arena = arena, .fields = fields, .compression = options.compression, .kind = kind };
        errdefer self.deinit();
        if (kind == .file) {
            try sink.writeAll(file_magic);
            try sink.splatByteAll(0, 2);
            self.position = 8;
        }
        const metadata = try format.schemaMessage(allocator, fields);
        defer allocator.free(metadata);
        try self.emit(metadata, &.{});
        return self;
    }

    /// Frees the field tree and the block lists. A stream or file not finished is
    /// incomplete: it has no end marker or no footer.
    pub fn deinit(self: *StreamWriter) void {
        self.dictionary_blocks.deinit(self.allocator);
        self.record_blocks.deinit(self.allocator);
        for (self.written.items) |item| self.allocator.free(item.body);
        self.written.deinit(self.allocator);
        self.arena.deinit();
        self.* = undefined;
    }

    /// Writes one encapsulated message: the continuation marker, the metadata
    /// length, the metadata, and each body piece padded to eight bytes.
    fn emit(self: *StreamWriter, metadata: []const u8, pieces: []const []const u8) WriteError!void {
        const sink = self.sink;
        try sink.writeInt(u32, continuation, .little);
        try sink.writeInt(u32, std.math.cast(u32, metadata.len) orelse return error.Overflow, .little);
        try sink.writeAll(metadata);
        var size: u64 = 8 + metadata.len;
        for (pieces) |piece| {
            try sink.writeAll(piece);
            const padded = std.mem.alignForward(usize, piece.len, 8);
            try sink.splatByteAll(0, padded - piece.len);
            size += padded;
        }
        self.position += size;
    }

    /// Writes the rows of a struct array whose children are the top-level fields,
    /// in schema order, as one record batch. The array is borrowed for the call.
    pub fn writeArray(self: *StreamWriter, array: *const arrow.Array) WriteError!void {
        if (self.state != .open) return error.InvalidState;
        errdefer self.state = .failed;
        if (array.n_children < 0 or @as(usize, @intCast(array.n_children)) != self.fields.len) return error.InvalidArray;
        if (array.length < 0 or array.null_count > 0) return error.InvalidArray;
        const length: usize = @intCast(array.length);
        const root_offset = try nonNegative(array.offset);
        var layout: Layout = .{ .allocator = self.allocator };
        defer layout.deinit();
        for (self.fields, 0..) |*field, i| {
            const child = try childArray(array, i);
            const start = try addOffset(root_offset, child.offset);
            try layout.add(field, child, start, length);
        }
        for (layout.dictionaries.items) |pending| try self.writeDictionary(pending);
        try self.writeRecord(&layout, length);
    }

    /// Writes every batch of an Arrow C stream whose schema has the shape of this
    /// writer's schema. Each array is released after it is written. The stream is
    /// not released; the caller finishes or deinitializes this writer.
    pub fn writeStream(self: *StreamWriter, stream: *arrow.Stream) WriteError!void {
        if (self.state != .open) return error.InvalidState;
        errdefer self.state = .failed;
        const get_schema = stream.get_schema orelse return error.StreamFailed;
        const get_next = stream.get_next orelse return error.StreamFailed;
        var schema: arrow.Schema = .{};
        const schema_status = get_schema(stream, &schema);
        if (schema_status != 0) return arrow.streamFailure(schema_status);
        defer if (schema.release) |release| release(&schema);
        var scratch = std.heap.ArenaAllocator.init(self.allocator);
        defer scratch.deinit();
        var next_id: i64 = 0;
        const fields = try topLevelFields(scratch.allocator(), &schema, &next_id);
        if (!sameFormats(self.fields, fields)) return error.InvalidSchema;
        while (true) {
            var array: arrow.Array = .{};
            const next_status = get_next(stream, &array);
            if (next_status != 0) return arrow.streamFailure(next_status);
            if (array.release == null) break;
            defer if (array.release) |release| release(&array);
            try self.writeArray(&array);
        }
    }

    /// Finishes the stream with its end-of-stream marker, or the file with its
    /// footer, and flushes the sink. No batch can follow.
    pub fn finish(self: *StreamWriter) WriteError!void {
        if (self.state != .open) return error.InvalidState;
        errdefer self.state = .failed;
        try self.writeEndOfStream();
        if (self.kind == .file) try self.writeFooter();
        try self.sink.flush();
        self.state = .finished;
    }

    fn writeEndOfStream(self: *StreamWriter) WriteError!void {
        try self.sink.writeInt(u32, continuation, .little);
        try self.sink.writeInt(u32, 0, .little);
    }

    /// The footer, its length, and the closing magic.
    fn writeFooter(self: *StreamWriter) WriteError!void {
        const footer = try format.footerBytes(self.allocator, self.fields, self.dictionary_blocks.items, self.record_blocks.items);
        defer self.allocator.free(footer);
        try self.sink.writeAll(footer);
        try self.sink.writeInt(u32, std.math.cast(u32, footer.len) orelse return error.Overflow, .little);
        try self.sink.writeAll(file_magic);
    }

    fn writeRecord(self: *StreamWriter, layout: *Layout, length: usize) WriteError!void {
        try self.encode(layout);
        const spans = try bodySpans(self.allocator, layout.pieces.items);
        defer self.allocator.free(spans.buffers);
        const metadata = try format.recordBatchMessage(self.allocator, .{
            .length = @intCast(length),
            .nodes = layout.nodes.items,
            .buffers = spans.buffers,
            .variadic = layout.variadic.items,
            .codec = self.compression,
        }, spans.body_length);
        defer self.allocator.free(metadata);
        const offset = self.position;
        try self.emit(metadata, layout.pieces.items);
        if (self.kind == .file) try self.record_blocks.append(self.allocator, try block(offset, metadata.len, spans.body_length));
    }

    fn writeDictionary(self: *StreamWriter, pending: Pending) WriteError!void {
        var layout: Layout = .{ .allocator = self.allocator };
        defer layout.deinit();
        const values = pending.array;
        try layout.add(&pending.field, values, try nonNegative(values.offset), try nonNegative(values.length));
        if (layout.dictionaries.items.len != 0) return error.UnsupportedType;
        if (self.kind == .file) if (try self.sameAsWritten(pending.id, values.length, layout.pieces.items)) return;
        try self.encode(&layout);
        const spans = try bodySpans(self.allocator, layout.pieces.items);
        defer self.allocator.free(spans.buffers);
        const metadata = try format.dictionaryBatchMessage(self.allocator, pending.id, .{
            .length = values.length,
            .nodes = layout.nodes.items,
            .buffers = spans.buffers,
            .variadic = layout.variadic.items,
            .codec = self.compression,
        }, spans.body_length);
        defer self.allocator.free(metadata);
        const offset = self.position;
        try self.emit(metadata, layout.pieces.items);
        if (self.kind == .file) try self.dictionary_blocks.append(self.allocator, try block(offset, metadata.len, spans.body_length));
    }

    /// For a file: whether the dictionary `id` was written with these values,
    /// so it is not written again. A different dictionary for a written id is
    /// `DictionaryReplacement`, since a file holds one dictionary per id (a
    /// stream may replace it). The first dictionary of an id is kept.
    fn sameAsWritten(self: *StreamWriter, id: i64, length: i64, pieces: []const []const u8) WriteError!bool {
        var size: usize = 8;
        for (pieces) |piece| size += 8 + piece.len;
        const body = try self.allocator.alloc(u8, size);
        var kept = false;
        defer if (!kept) self.allocator.free(body);
        std.mem.writeInt(i64, body[0..8], length, .little);
        var at: usize = 8;
        for (pieces) |piece| {
            std.mem.writeInt(u64, body[at..][0..8], piece.len, .little);
            @memcpy(body[at + 8 ..][0..piece.len], piece);
            at += 8 + piece.len;
        }
        for (self.written.items) |item| if (item.id == id) {
            if (std.mem.eql(u8, item.body, body)) return true;
            return error.DictionaryReplacement;
        };
        try self.written.append(self.allocator, .{ .id = id, .body = body });
        kept = true;
        return false;
    }

    /// The footer entry of one message. Offsets and lengths past the format's
    /// signed fields fail with `Overflow`.
    fn block(offset: u64, metadata_length: usize, body_length: i64) WriteError!format.Block {
        return .{
            .offset = std.math.cast(i64, offset) orelse return error.Overflow,
            .metadata_length = std.math.cast(i32, 8 + metadata_length) orelse return error.Overflow,
            .body_length = body_length,
        };
    }

    /// Replaces the body pieces with their compressed form, when the writer compresses.
    fn encode(self: *StreamWriter, layout: *Layout) WriteError!void {
        const codec = self.compression orelse return;
        try compression.encodePieces(layout.allocator, codec, layout.pieces.items, &layout.owned);
    }
};

/// Writes an Arrow IPC file: the magic, the messages of a stream, and a footer
/// that locates the dictionary and record batch messages. The methods are those
/// of `StreamWriter`, and `finish` writes the footer.
pub const FileWriter = struct {
    inner: StreamWriter,

    /// Borrows `sink` until `deinit`, as `StreamWriter.init` does.
    pub fn init(allocator: std.mem.Allocator, sink: *std.Io.Writer, schema: *const arrow.Schema, options: WriterOptions) WriteError!FileWriter {
        return .{ .inner = try StreamWriter.openFile(allocator, sink, schema, options) };
    }

    pub fn deinit(self: *FileWriter) void {
        self.inner.deinit();
        self.* = undefined;
    }

    pub fn writeArray(self: *FileWriter, array: *const arrow.Array) WriteError!void {
        return self.inner.writeArray(array);
    }

    pub fn writeStream(self: *FileWriter, stream: *arrow.Stream) WriteError!void {
        return self.inner.writeStream(stream);
    }

    pub fn finish(self: *FileWriter) WriteError!void {
        return self.inner.finish();
    }
};

/// The values of a dictionary a file has written: its length, then each body
/// piece behind its length, before compression.
const Written = struct { id: i64, body: []u8 };

/// A dictionary to write before the record batch that uses it.
const Pending = struct {
    id: i64,
    field: format.Field,
    array: *const arrow.Array,
};

/// The nodes, body pieces, and variadic counts of one message, with the owned
/// scratch its pieces may point into.
const Layout = struct {
    allocator: std.mem.Allocator,
    nodes: std.ArrayList(format.FieldNode) = .empty,
    pieces: std.ArrayList([]const u8) = .empty,
    variadic: std.ArrayList(i64) = .empty,
    dictionaries: std.ArrayList(Pending) = .empty,
    owned: std.ArrayList([]u8) = .empty,

    fn deinit(self: *Layout) void {
        for (self.owned.items) |bytes| self.allocator.free(bytes);
        self.owned.deinit(self.allocator);
        self.nodes.deinit(self.allocator);
        self.pieces.deinit(self.allocator);
        self.variadic.deinit(self.allocator);
        self.dictionaries.deinit(self.allocator);
    }

    fn scratch(self: *Layout, len: usize) WriteError![]u8 {
        const bytes = try self.allocator.alloc(u8, len);
        errdefer self.allocator.free(bytes);
        try self.owned.append(self.allocator, bytes);
        return bytes;
    }

    fn push(self: *Layout, piece: []const u8) WriteError!void {
        try self.pieces.append(self.allocator, piece);
    }

    /// Lays out one field of `array` from physical index `start` over `length`
    /// values, and its children. A dictionary field writes its indices here and
    /// queues its entries.
    fn add(self: *Layout, field: *const format.Field, array: *const arrow.Array, start: usize, length: usize) WriteError!void {
        const nulls = try nullCount(array, start, length);
        try self.nodes.append(self.allocator, .{ .length = @intCast(length), .null_count = @intCast(nulls) });
        if (field.dictionary) |dictionary| {
            try self.validity(array, start, length, nulls);
            try self.fixed(array, start, length, try format.fixedWidth(dictionary.index));
            const values = array.dictionary orelse return error.InvalidArray;
            var value = field.*;
            value.dictionary = null;
            try self.dictionaries.append(self.allocator, .{ .id = dictionary.id, .field = value, .array = values });
            return;
        }
        switch (field.type) {
            .bool => {
                try self.validity(array, start, length, nulls);
                try self.bitmap(array, 1, start, length);
            },
            .int, .float, .decimal, .date, .time, .timestamp, .fixed_binary => {
                try self.validity(array, start, length, nulls);
                try self.fixed(array, start, length, try format.fixedWidth(field.type));
            },
            .binary, .utf8 => try self.variable(array, start, length, nulls, false),
            .large_binary, .large_utf8 => try self.variable(array, start, length, nulls, true),
            .binary_view, .utf8_view => {
                try self.validity(array, start, length, nulls);
                try self.views(array, start, length);
            },
            .list, .map => try self.list(array, field, start, length, nulls, false),
            .large_list => try self.list(array, field, start, length, nulls, true),
            .struct_ => {
                try self.validity(array, start, length, nulls);
                if (field.children.len != try childCount(array)) return error.InvalidArray;
                for (field.children, 0..) |*child_field, i| {
                    const child = try childArray(array, i);
                    try self.add(child_field, child, try addOffset(start, child.offset), length);
                }
            },
        }
    }

    /// The validity bitmap, or no buffer when the values have no nulls.
    fn validity(self: *Layout, array: *const arrow.Array, start: usize, length: usize, nulls: usize) WriteError!void {
        if (nulls == 0) return self.push(&.{});
        const raw = try bufferAt(array, 0) orelse return error.InvalidArray;
        try self.pushBitmap(raw, start, length);
    }

    fn bitmap(self: *Layout, array: *const arrow.Array, index: usize, start: usize, length: usize) WriteError!void {
        const raw = try bufferAt(array, index) orelse {
            if (length == 0) return self.push(&.{});
            return error.InvalidArray;
        };
        try self.pushBitmap(raw, start, length);
    }

    /// Pushes the bits `start` to `start + length` of `raw`: in place when `start`
    /// is a byte boundary, otherwise copied to bit zero.
    fn pushBitmap(self: *Layout, raw: [*]const u8, start: usize, length: usize) WriteError!void {
        const end_bytes = (try checkedAdd(try checkedAdd(start, length), 7)) / 8;
        if (start % 8 == 0) return self.push(raw[start / 8 ..][0 .. end_bytes - start / 8]);
        const out = try self.scratch((length + 7) / 8);
        @memset(out, 0);
        bits.copy(out, 0, raw[0..end_bytes], start, length);
        return self.push(out);
    }

    fn fixed(self: *Layout, array: *const arrow.Array, start: usize, length: usize, width: usize) WriteError!void {
        const raw = try bufferAt(array, 1) orelse {
            if (length == 0) return self.push(&.{});
            return error.InvalidArray;
        };
        const from = std.math.mul(usize, start, width) catch return error.Overflow;
        const count = std.math.mul(usize, length, width) catch return error.Overflow;
        try self.push(raw[from..][0..count]);
    }

    /// Offsets of a variable-width array, and its data bytes from the base offset.
    fn variable(self: *Layout, array: *const arrow.Array, start: usize, length: usize, nulls: usize, wide: bool) WriteError!void {
        try self.validity(array, start, length, nulls);
        const span = try self.offsets(array, start, length, wide);
        const size: usize = @intCast(span.end - span.base);
        if (size == 0) return self.push(&.{});
        const raw = try bufferAt(array, 2) orelse return error.InvalidArray;
        try self.push(raw[@intCast(span.base)..][0..size]);
    }

    /// The views of `length` values, then the data buffers. The views name them
    /// by index, so they are written whole, and their count is the field's
    /// variadic count.
    fn views(self: *Layout, array: *const arrow.Array, start: usize, length: usize) WriteError!void {
        const count = try dataBufferCount(array);
        const raw = try bufferAt(array, 1) orelse {
            if (length != 0) return error.InvalidArray;
            try self.push(&.{});
            return self.variadicCount(count);
        };
        const from = try checkedMul(start, 16);
        const view_array = raw[from..][0..try checkedMul(length, 16)];
        const sizes = try bufferAt(array, 2 + count);
        if (count > 0 and sizes == null) return error.InvalidArray;
        try checkViews(view_array, count, sizes);
        try self.push(view_array);
        for (0..count) |i| {
            const raw_sizes = sizes orelse return error.InvalidArray;
            const value = std.mem.readInt(i64, raw_sizes[i * 8 ..][0..8], .little);
            const size = std.math.cast(usize, value) orelse return error.InvalidArray;
            if (size == 0) {
                try self.push(&.{});
            } else {
                const data = try bufferAt(array, 2 + i) orelse return error.InvalidArray;
                try self.push(data[0..size]);
            }
        }
        try self.variadicCount(count);
    }

    fn variadicCount(self: *Layout, count: usize) WriteError!void {
        try self.variadic.append(self.allocator, @intCast(count));
    }

    fn list(self: *Layout, array: *const arrow.Array, field: *const format.Field, start: usize, length: usize, nulls: usize, wide: bool) WriteError!void {
        try self.validity(array, start, length, nulls);
        const span = try self.offsets(array, start, length, wide);
        if (array.n_children != 1 or field.children.len != 1) return error.InvalidArray;
        const child = try childArray(array, 0);
        const child_start = try addOffset(try nonNegative(child.offset), span.base);
        const child_length = span.end - span.base;
        try self.add(&field.children[0], child, child_start, @intCast(child_length));
    }

    /// Pushes the offsets of `length` values from `start`, rebased to zero when
    /// the base is above zero, and returns the values' base and end offsets.
    fn offsets(self: *Layout, array: *const arrow.Array, start: usize, length: usize, wide: bool) WriteError!Span {
        const width: usize = if (wide) 8 else 4;
        const entries = try checkedAdd(length, 1);
        const raw = try bufferAt(array, 1) orelse {
            if (length != 0) return error.InvalidArray;
            const zero = try self.scratch(width);
            @memset(zero, 0);
            try self.push(zero);
            return .{ .base = 0, .end = 0 };
        };
        const base = try offsetAt(raw, start, wide);
        const end = try offsetAt(raw, try checkedAdd(start, length), wide);
        if (base < 0 or end < base) return error.InvalidArray;
        if (base == 0) {
            // The offsets are copied as they are, so they get the same checks as the rebased path.
            var previous: i64 = 0;
            for (0..entries) |i| {
                const value = try offsetAt(raw, start + i, wide);
                if (value < previous or value > end) return error.InvalidArray;
                previous = value;
            }
            const from = try checkedMul(start, width);
            try self.push(raw[from..][0..try checkedMul(entries, width)]);
            return .{ .base = 0, .end = end };
        }
        const out = try self.scratch(try checkedMul(entries, width));
        // Every offset must lie in [base, end] and not decrease, so each rebased
        // value fits the i32 that a 32-bit offsets buffer stores.
        var previous = base;
        for (0..entries) |i| {
            const value = try offsetAt(raw, start + i, wide);
            if (value < previous or value > end) return error.InvalidArray;
            previous = value;
            const rebased = value - base;
            if (wide) {
                std.mem.writeInt(i64, out[i * 8 ..][0..8], rebased, .little);
            } else {
                const narrow = std.math.cast(i32, rebased) orelse return error.InvalidArray;
                std.mem.writeInt(i32, out[i * 4 ..][0..4], narrow, .little);
            }
        }
        try self.push(out);
        return .{ .base = base, .end = end };
    }
};

const Span = struct { base: i64, end: i64 };

const BodySpans = struct { buffers: []format.BufferSpan, body_length: i64 };

/// The offset and length of each body piece, each piece padded to eight bytes.
fn bodySpans(allocator: std.mem.Allocator, pieces: []const []const u8) WriteError!BodySpans {
    const buffers = try allocator.alloc(format.BufferSpan, pieces.len);
    var position: i64 = 0;
    for (pieces, buffers) |piece, *span| {
        span.* = .{ .offset = position, .length = @intCast(piece.len) };
        position += @intCast(std.mem.alignForward(usize, piece.len, 8));
    }
    return .{ .buffers = buffers, .body_length = position };
}

/// The child at `index` of an array. A producer that counts children must give
/// their pointer, so a missing pointer is refused.
fn childArray(array: *const arrow.Array, index: usize) WriteError!*const arrow.Array {
    const children = array.children orelse return error.InvalidArray;
    return children[index];
}

/// The child at `index` of a schema. A schema that counts children must give
/// their pointer, so a missing pointer is refused.
fn childSchema(schema: *const arrow.Schema, index: usize) WriteError!*const arrow.Schema {
    const children = schema.children orelse return error.InvalidSchema;
    return children[index];
}

fn nonNegative(value: i64) WriteError!usize {
    return std.math.cast(usize, value) orelse error.InvalidArray;
}

fn childCount(array: *const arrow.Array) WriteError!usize {
    return nonNegative(array.n_children);
}

fn addOffset(base: usize, offset: i64) WriteError!usize {
    const delta = try nonNegative(offset);
    return std.math.add(usize, base, delta) catch error.Overflow;
}

/// The buffer at `index`, or null when the producer gives no pointer for it.
fn bufferAt(array: *const arrow.Array, index: usize) WriteError!?[*]const u8 {
    if (array.n_buffers < 0 or index >= @as(usize, @intCast(array.n_buffers))) return error.InvalidArray;
    const buffers = array.buffers orelse return null;
    const ptr = buffers[index] orelse return null;
    return @ptrCast(ptr);
}

/// The data buffers of a view array: every buffer between the views and the sizes.
fn dataBufferCount(array: *const arrow.Array) WriteError!usize {
    if (array.n_buffers < 3) return error.InvalidArray;
    return @intCast(array.n_buffers - 3);
}

/// Checks each view of a view array with `count` data buffers, whose sizes are
/// the 64-bit entries of `sizes`. A view longer than the inline limit must name
/// a data buffer and a range inside its size.
fn checkViews(views: []const u8, count: usize, sizes: ?[*]const u8) WriteError!void {
    var i: usize = 0;
    while (i < views.len) : (i += arrow.view_bytes) {
        const view = views[i..][0..arrow.view_bytes];
        const length = std.mem.readInt(i32, view[0..4], .little);
        if (length < 0) return error.InvalidArray;
        if (length <= arrow.view_inline_max) continue;
        const buffer = std.mem.readInt(i32, view[8..12], .little);
        const offset = std.mem.readInt(i32, view[12..16], .little);
        if (buffer < 0 or @as(usize, @intCast(buffer)) >= count or offset < 0) return error.InvalidArray;
        const raw_sizes = sizes orelse return error.InvalidArray;
        const size = std.mem.readInt(i64, raw_sizes[@as(usize, @intCast(buffer)) * 8 ..][0..8], .little);
        if (size < 0 or @as(i64, offset) + length > size) return error.InvalidArray;
    }
}

fn offsetAt(raw: [*]const u8, index: usize, wide: bool) WriteError!i64 {
    const at = try checkedMul(index, if (wide) 8 else 4);
    if (wide) return std.mem.readInt(i64, raw[at..][0..8], .little);
    return std.mem.readInt(i32, raw[at..][0..4], .little);
}

const checkedAdd = arrow.checkedAdd;
const checkedMul = arrow.checkedMul;

/// The number of nulls among `length` values from `start`. A whole array with a
/// known count reports that count; anything else counts the bitmap.
fn nullCount(array: *const arrow.Array, start: usize, length: usize) WriteError!usize {
    if (start == try nonNegative(array.offset) and length == try nonNegative(array.length) and array.null_count >= 0) {
        return @intCast(array.null_count);
    }
    const raw = try bufferAt(array, 0) orelse return 0;
    const end_bytes = (start + length + 7) / 8;
    return length - bits.count(raw[0..end_bytes], start, length);
}

// --- The schema ---

/// The top-level fields of a struct schema, copied into `arena`.
fn topLevelFields(arena: std.mem.Allocator, schema: *const arrow.Schema, next_id: *i64) WriteError![]format.Field {
    const text = std.mem.span(schema.format orelse return error.InvalidSchema);
    if (!std.mem.eql(u8, text, "+s") or schema.dictionary != null) return error.InvalidSchema;
    return childFields(arena, schema, next_id, 0);
}

fn childFields(arena: std.mem.Allocator, schema: *const arrow.Schema, next_id: *i64, depth: usize) WriteError![]format.Field {
    if (depth > max_depth) return error.UnsupportedType;
    if (schema.n_children < 0) return error.InvalidSchema;
    const count: usize = @intCast(schema.n_children);
    const fields = try arena.alloc(format.Field, count);
    for (fields, 0..) |*field, i| {
        const child = try childSchema(schema, i);
        field.* = try fieldOf(arena, child, next_id, depth + 1);
    }
    return fields;
}

fn fieldOf(arena: std.mem.Allocator, schema: *const arrow.Schema, next_id: *i64, depth: usize) WriteError!format.Field {
    const text = std.mem.span(schema.format orelse return error.InvalidSchema);
    const name = if (schema.name) |name_text| try arena.dupe(u8, std.mem.span(name_text)) else "";
    const nullable = schema.flags & 2 != 0;
    if (schema.dictionary) |values| {
        if (values.dictionary != null) return error.UnsupportedType;
        const index = try format.fromFormat(text);
        if (index != .int) return error.InvalidSchema;
        const value_text = std.mem.span(values.format orelse return error.InvalidSchema);
        const value_type = try ownType(arena, try format.fromFormat(value_text));
        const id = next_id.*;
        next_id.* += 1;
        const children = try childFields(arena, values, next_id, depth);
        try checkChildren(value_type, children.len);
        return .{
            .name = name,
            .nullable = nullable,
            .type = value_type,
            .dictionary = .{ .id = id, .index = index, .ordered = schema.flags & 1 != 0 },
            .children = children,
        };
    }
    var t = try ownType(arena, try format.fromFormat(text));
    if (t == .map) t.map.keys_sorted = schema.flags & 4 != 0;
    const children = try childFields(arena, schema, next_id, depth);
    try checkChildren(t, children.len);
    return .{ .name = name, .nullable = nullable, .type = t, .children = children };
}

fn ownType(arena: std.mem.Allocator, t: format.Type) WriteError!format.Type {
    return switch (t) {
        .timestamp => |timestamp| .{ .timestamp = .{ .unit = timestamp.unit, .zone = try arena.dupe(u8, timestamp.zone) } },
        else => t,
    };
}

fn checkChildren(t: format.Type, count: usize) WriteError!void {
    const expected: ?usize = switch (t) {
        .list, .large_list, .map => 1,
        .struct_ => null,
        else => 0,
    };
    if (expected) |want| {
        if (count != want) return error.InvalidSchema;
    }
}

/// Whether two field trees have the same types, dictionaries, and nesting. Names
/// and nullability may differ.
fn sameFormats(a: []const format.Field, b: []const format.Field) bool {
    if (a.len != b.len) return false;
    for (a, b) |left, right| {
        if (!sameType(left.type, right.type)) return false;
        if (left.dictionary == null or right.dictionary == null) {
            if (left.dictionary != null or right.dictionary != null) return false;
        } else {
            const x = left.dictionary.?;
            const y = right.dictionary.?;
            if (x.id != y.id or x.ordered != y.ordered or !sameType(x.index, y.index)) return false;
        }
        if (!sameFormats(left.children, right.children)) return false;
    }
    return true;
}

/// Type equality that compares zone names by their bytes, not their addresses.
fn sameType(a: format.Type, b: format.Type) bool {
    if (std.meta.activeTag(a) != std.meta.activeTag(b)) return false;
    return switch (a) {
        .timestamp => |left| left.unit == b.timestamp.unit and std.mem.eql(u8, left.zone, b.timestamp.zone),
        else => std.meta.eql(a, b),
    };
}
