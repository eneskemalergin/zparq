//! Arrow IPC streams and files: a reader, a writer, the flatbuffer messages that both consist of,
//! and the compression of bodies.
//!
//! The reader checks a message before it trusts it: its framing, extents, offsets, null counts,
//! views, and dictionary indices. An array points into the body of its message, which is kept until
//! the last array on it is released. A file is read as the stream that it contains, and has to hold
//! as many messages as its footer counts.
//!
//! The writer takes the schema and arrays of `RecordWriter`. Values go out where they lie, and only
//! bitmaps and offsets of a slice are moved to start at 0. A dictionary goes out before each batch
//! that uses it. A file has room for one per field, so another one fails with
//! `DictionaryReplacement`.

const std = @import("std");

const arrow = @import("arrow.zig");
const bits = @import("bits.zig");
const codec_mod = @import("codec.zig");
const compat = @import("compat.zig");
const memory = @import("memory.zig");

// --- Reader ---

pub const ReaderOptions = struct {
    max_message_metadata_bytes: usize = 64 * 1024 * 1024,
    max_message_body_bytes: usize = 256 * 1024 * 1024,
};

pub const ReadError = error{
    OutOfMemory,
    ReadFailed,
    TruncatedStream,
    InvalidStream,
    InvalidFlatbuffer,
    InvalidSchema,
    InvalidArray,
    InvalidBody,
    UnsupportedType,
    MetadataTooLarge,
    BodyTooLarge,
    InvalidState,
    Overflow,
};

const continuation: u32 = 0xFFFF_FFFF;

const read_chunk = 1024 * 1024;

pub const StreamReader = struct {
    allocator: std.mem.Allocator,
    source: *std.Io.Reader,
    options: ReaderOptions,
    arena: std.heap.ArenaAllocator,
    fields: []const Field,
    dictionaries: std.ArrayList(LoadedDictionary) = .empty,
    messages_left: ?usize = null,
    state: enum { open, finished, failed } = .open,

    pub fn init(allocator: std.mem.Allocator, source: *std.Io.Reader, options: ReaderOptions) ReadError!StreamReader {
        return open(allocator, source, options, null);
    }

    fn open(allocator: std.mem.Allocator, source: *std.Io.Reader, options: ReaderOptions, messages: ?usize) ReadError!StreamReader {
        var self: StreamReader = .{ .allocator = allocator, .source = source, .options = options, .arena = .init(allocator), .fields = &.{}, .messages_left = messages };
        errdefer self.deinit();
        var frame = (try self.readFrame()) orelse return error.InvalidStream;
        defer frame.deinit();
        if (frame.message.kind != .schema) return error.InvalidStream;
        var budget: memory.Budget = .{ .used = 0, .limit = options.max_message_metadata_bytes };
        var charge: memory.BudgetAllocator = .{ .backing = self.arena.allocator(), .budget = &budget };
        self.fields = readSchema(charge.allocator(), frame.message.header) catch |err| {
            return if (err == error.OutOfMemory and budget.denied) error.MetadataTooLarge else err;
        };
        return self;
    }

    pub fn deinit(self: *StreamReader) void {
        for (self.dictionaries.items) |*dictionary| dictionary.batch.deinit(self.allocator);
        self.dictionaries.deinit(self.allocator);
        self.arena.deinit();
        self.* = undefined;
    }

    pub fn arrowSchema(self: *StreamReader) ReadError!arrow.Schema {
        if (self.state != .open) return error.InvalidState;
        const owner = try arrow.SchemaOwner.create(self.allocator);
        errdefer owner.destroy();
        var schema = try owner.add("+s", "");
        try exportFields(owner, &schema, self.fields);
        return schema;
    }

    pub fn nextArray(self: *StreamReader) ReadError!?arrow.Array {
        if (self.state == .finished) return null;
        if (self.state != .open) return error.InvalidState;
        errdefer self.state = .failed;
        while (try self.readFrame()) |next| {
            var frame = next;
            defer frame.deinit();
            switch (frame.message.kind) {
                .dictionary_batch => try self.storeDictionary(&frame),
                .record_batch => return try self.buildRecord(&frame),
                .schema, .none => return error.InvalidStream,
            }
        }
        self.state = .finished;
        return null;
    }

    fn readFrame(self: *StreamReader) ReadError!?Frame {
        if (self.messages_left) |left| {
            if (left == 0) return self.endFile();
            self.messages_left = left - 1;
        }
        if (!try self.hasInput()) return if (self.messages_left == null) null else error.TruncatedStream;
        if (try self.takeU32() != continuation) return error.InvalidStream;
        const length = try self.takeU32();
        if (length == 0) return null;
        if (length > self.options.max_message_metadata_bytes) return error.MetadataTooLarge;
        if (length % 8 != 0) return error.InvalidStream;
        const metadata = try self.readBytes(length);
        errdefer self.allocator.free(metadata);
        const message = try readMessage(metadata);
        if (message.body_length > self.options.max_message_body_bytes) return error.BodyTooLarge;
        if (@rem(message.body_length, 8) != 0) return error.InvalidStream;
        const body = try Body.wrap(self.allocator, try self.readBytes(@intCast(message.body_length)));
        return .{ .allocator = self.allocator, .metadata = metadata, .message = message, .body = body };
    }

    fn readBytes(self: *StreamReader, length: usize) ReadError![]align(8) u8 {
        var bytes = try self.allocator.alignedAlloc(u8, .@"8", @min(length, read_chunk));
        errdefer self.allocator.free(bytes);
        var filled: usize = 0;
        while (filled < length) {
            if (filled == bytes.len) bytes = try self.allocator.realloc(bytes, @min(length, 2 * bytes.len));
            self.source.readSliceAll(bytes[filled..]) catch |err| return truncated(err);
            filled = bytes.len;
        }
        return bytes;
    }

    fn takeU32(self: *StreamReader) ReadError!u32 {
        return self.source.takeInt(u32, .little) catch |err| truncated(err);
    }

    fn endFile(self: *StreamReader) ReadError!?Frame {
        if (!try self.hasInput()) return null;
        if (try self.takeU32() != continuation or try self.takeU32() != 0 or try self.hasInput()) return error.InvalidStream;
        return null;
    }

    fn hasInput(self: *StreamReader) ReadError!bool {
        _ = self.source.peekByte() catch |err| return if (err == error.EndOfStream) false else error.ReadFailed;
        return true;
    }

    fn storeDictionary(self: *StreamReader, frame: *Frame) ReadError!void {
        const table = frame.message.header;
        if ((try table.scalar(u8, 2, 0)) != 0) return error.UnsupportedType;
        const id = try table.scalar(i64, 0, 0);
        var batch: LoadedBatch = try .load(self.allocator, (try table.table(1)) orelse return error.InvalidSchema, frame.body, self.options.max_message_body_bytes);
        errdefer batch.deinit(self.allocator);
        const known = findDictionary(self.dictionaries.items, id) orelse return self.dictionaries.append(self.allocator, .{ .id = id, .batch = batch });
        known.batch.deinit(self.allocator);
        known.batch = batch;
    }

    fn buildRecord(self: *StreamReader, frame: *Frame) ReadError!arrow.Array {
        var batch: LoadedBatch = try .load(self.allocator, frame.message.header, frame.body, self.options.max_message_body_bytes);
        defer batch.deinit(self.allocator);
        const owner = try ArrayOwner.create(self.allocator);
        errdefer owner.destroy();
        try owner.keep(batch.body);
        var cursor: BatchCursor = .{ .owner = owner, .batch = &batch, .dictionaries = self.dictionaries.items };
        const children = try cursor.takeFields(self.fields, batch.length);
        try cursor.finish();
        return owner.add(&.{null}, children, batch.length, 0);
    }
};

fn truncated(err: error{ EndOfStream, ReadFailed }) ReadError {
    return if (err == error.EndOfStream) error.TruncatedStream else error.ReadFailed;
}

const Body = struct {
    allocator: std.mem.Allocator,
    references: usize = 1,
    bytes: []align(8) u8,

    fn wrap(allocator: std.mem.Allocator, bytes: []align(8) u8) error{OutOfMemory}!*Body {
        errdefer allocator.free(bytes);
        const body = try allocator.create(Body);
        body.* = .{ .allocator = allocator, .bytes = bytes };
        return body;
    }

    fn release(body: *Body) void {
        body.references -= 1;
        if (body.references > 0) return;
        const allocator = body.allocator;
        allocator.free(body.bytes);
        allocator.destroy(body);
    }
};

const Frame = struct {
    allocator: std.mem.Allocator,
    metadata: []align(8) u8,
    message: Message,
    body: *Body,

    fn deinit(frame: *Frame) void {
        frame.body.release();
        frame.allocator.free(frame.metadata);
    }
};

const LoadedBatch = struct {
    length: usize,
    nodes: []Node = &.{},
    buffers: []Span = &.{},
    variadic: []Count = &.{},
    body: *Body,

    fn load(allocator: std.mem.Allocator, table: Table, body: *Body, most_bytes: usize) ReadError!LoadedBatch {
        const length = try table.scalar(i64, 0, 0);
        if (length < 0) return error.InvalidSchema;
        var batch: LoadedBatch = .{ .length = std.math.cast(usize, length) orelse return error.Overflow, .body = body };
        body.references += 1;
        errdefer batch.deinit(allocator);
        batch.nodes = try readStructs(Node, allocator, (try table.vector(1)) orelse return error.InvalidSchema);
        batch.buffers = try readStructs(Span, allocator, (try table.vector(2)) orelse return error.InvalidSchema);
        if (try table.vector(4)) |counts| batch.variadic = try readStructs(Count, allocator, counts);
        if (try table.table(3)) |compression| {
            if ((try compression.scalar(u8, 1, 0)) != 0) return error.UnsupportedType;
            const codec = std.enums.fromInt(BodyCodec, try compression.scalar(u8, 0, 0)) orelse return error.UnsupportedType;
            const decoded = try Body.wrap(allocator, try decodeBody(allocator, codec, body.bytes, batch.buffers, most_bytes));
            batch.body.release();
            batch.body = decoded;
        }
        return batch;
    }

    fn deinit(batch: *LoadedBatch, allocator: std.mem.Allocator) void {
        batch.body.release();
        allocator.free(batch.nodes);
        allocator.free(batch.buffers);
        allocator.free(batch.variadic);
    }
};

const LoadedDictionary = struct { id: i64, batch: LoadedBatch };

fn findDictionary(dictionaries: []LoadedDictionary, id: i64) ?*LoadedDictionary {
    for (dictionaries) |*dictionary| if (dictionary.id == id) return dictionary;
    return null;
}

const ArrayOwner = struct {
    allocator: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    bodies: std.ArrayList(*Body) = .empty,
    references: usize = 0,

    fn create(allocator: std.mem.Allocator) error{OutOfMemory}!*ArrayOwner {
        const owner = try allocator.create(ArrayOwner);
        owner.* = .{ .allocator = allocator, .arena = .init(allocator) };
        return owner;
    }

    fn destroy(owner: *ArrayOwner) void {
        const allocator = owner.allocator;
        for (owner.bodies.items) |body| body.release();
        owner.arena.deinit();
        allocator.destroy(owner);
    }

    pub fn release(owner: *ArrayOwner) void {
        owner.references -= 1;
        if (owner.references == 0) owner.destroy();
    }

    fn keep(owner: *ArrayOwner, body: *Body) error{OutOfMemory}!void {
        try owner.bodies.append(owner.arena.allocator(), body);
        body.references += 1;
    }

    fn add(owner: *ArrayOwner, buffers: []const ?*const anyopaque, children: []*arrow.Array, length: usize, nulls: usize) error{OutOfMemory}!arrow.Array {
        const kept = try owner.arena.allocator().dupe(?*const anyopaque, buffers);
        owner.references += 1;
        return .{
            .length = @intCast(length),
            .null_count = @intCast(nulls),
            .n_buffers = @intCast(kept.len),
            .buffers = kept.ptr,
            .n_children = @intCast(children.len),
            .children = if (children.len == 0) null else children.ptr,
            .release = arrow.releaseWith(arrow.Array, ArrayOwner),
            .private_data = owner,
        };
    }
};

const no_views: [arrow.view_bytes]u8 align(8) = @splat(0);

const BatchCursor = struct {
    owner: *ArrayOwner,
    batch: *const LoadedBatch,
    dictionaries: []LoadedDictionary,
    node: usize = 0,
    buffer: usize = 0,
    variadic: usize = 0,

    fn takeFields(cursor: *BatchCursor, fields: []const Field, length: ?usize) ReadError![]*arrow.Array {
        const arena = cursor.owner.arena.allocator();
        const arrays = try arena.alloc(*arrow.Array, fields.len);
        for (fields, arrays) |*field, *array| {
            array.* = try arena.create(arrow.Array);
            array.*.* = try cursor.takeField(field, length);
        }
        return arrays;
    }

    fn takeField(cursor: *BatchCursor, field: *const Field, expected: ?usize) ReadError!arrow.Array {
        if (cursor.node == cursor.batch.nodes.len) return error.InvalidStream;
        const node = cursor.batch.nodes[cursor.node];
        cursor.node += 1;
        const length = std.math.cast(usize, node.length) orelse return error.InvalidArray;
        const nulls = std.math.cast(usize, node.null_count) orelse return error.InvalidArray;
        if (nulls > length or length != expected orelse length) return error.InvalidArray;
        const arena = cursor.owner.arena.allocator();
        var buffers: std.ArrayList(?*const anyopaque) = .empty;
        try buffers.append(arena, try cursor.takeValidity(length, nulls));
        var children: []*arrow.Array = &.{};
        if (field.dictionary) |dictionary| {
            const indices = try cursor.takeSlots(length, dictionary.index.width);
            try buffers.append(arena, if (length == 0) null else indices.ptr);
            var array = try cursor.owner.add(buffers.items, children, length, nulls);
            array.dictionary = try cursor.entriesOf(field, dictionary, indices, buffers.items[0], length);
            return array;
        }
        switch (field.format.store) {
            .boolean, .fixed => {
                const slots = if (field.format.store == .fixed) try cursor.takeSlots(length, field.format.width) else try cursor.takeSlots(length / 8 + @intFromBool(length % 8 != 0), 1);
                try buffers.append(arena, if (length == 0) null else slots.ptr);
            },
            .var32, .var64 => {
                const offsets, const end = try cursor.takeOffsets(length, field.format.store == .var64);
                const data = try cursor.takeBuffer();
                if (end > data.len) return error.InvalidArray;
                try buffers.appendSlice(arena, &.{ offsets, data.ptr });
            },
            .view => {
                const views = try cursor.takeSlots(length, arrow.view_bytes);
                if (cursor.variadic == cursor.batch.variadic.len) return error.InvalidStream;
                const count = std.math.cast(usize, cursor.batch.variadic[cursor.variadic].count) orelse return error.InvalidStream;
                cursor.variadic += 1;
                if (count > cursor.batch.buffers.len - cursor.buffer) return error.InvalidStream;
                const sizes = try arena.alloc(i64, count);
                try buffers.append(arena, if (length == 0) &no_views else views.ptr);
                for (sizes) |*size| {
                    const data = try cursor.takeBuffer();
                    size.* = @intCast(data.len);
                    try buffers.append(arena, data.ptr);
                }
                try arrow.checkViews(views, sizes);
                try buffers.append(arena, sizes.ptr);
            },
            .list32, .list64 => {
                const offsets, const end = try cursor.takeOffsets(length, field.format.store == .list64);
                try buffers.append(arena, offsets);
                children = try cursor.takeFields(field.children, null);
                if (end > children[0].length) return error.InvalidArray;
            },
            .structure => children = try cursor.takeFields(field.children, length),
        }
        return cursor.owner.add(buffers.items, children, length, nulls);
    }

    fn entriesOf(cursor: *BatchCursor, field: *const Field, dictionary: Dictionary, indices: []const u8, validity: ?*const anyopaque, length: usize) ReadError!*arrow.Array {
        const entry = findDictionary(cursor.dictionaries, dictionary.id) orelse return error.InvalidStream;
        const width = dictionary.index.width;
        const signed = dictionary.index.code == 1;
        for (0..length) |i| {
            if (validity) |bitmap| if (!bits.get(@as([*]const u8, @ptrCast(bitmap))[0 .. i / 8 + 1], i)) continue;
            const index = bits.loadBytes(indices[0 .. length * width], i * width, width);
            if (index >= entry.batch.length or (signed and index >> @intCast(8 * width - 1) != 0)) return error.InvalidArray;
        }
        var values = field.*;
        values.dictionary = null;
        try cursor.owner.keep(entry.batch.body);
        var of_entries: BatchCursor = .{ .owner = cursor.owner, .batch = &entry.batch, .dictionaries = cursor.dictionaries };
        const arrays = try of_entries.takeFields(&.{values}, entry.batch.length);
        try of_entries.finish();
        return arrays[0];
    }

    fn finish(cursor: *const BatchCursor) ReadError!void {
        const batch = cursor.batch;
        if (cursor.node != batch.nodes.len or cursor.buffer != batch.buffers.len or cursor.variadic != batch.variadic.len) return error.InvalidStream;
    }

    fn takeBuffer(cursor: *BatchCursor) ReadError![]const u8 {
        if (cursor.buffer == cursor.batch.buffers.len) return error.InvalidStream;
        const span = cursor.batch.buffers[cursor.buffer];
        cursor.buffer += 1;
        return span.of(cursor.batch.body.bytes) orelse error.InvalidStream;
    }

    fn takeSlots(cursor: *BatchCursor, count: usize, width: usize) ReadError![]const u8 {
        const bytes = try cursor.takeBuffer();
        const size = std.math.mul(usize, count, width) catch return error.Overflow;
        return if (bytes.len < size) error.InvalidArray else bytes[0..size];
    }

    fn takeValidity(cursor: *BatchCursor, length: usize, nulls: usize) ReadError!?*const anyopaque {
        const bytes = try cursor.takeBuffer();
        if (bytes.len == 0 and nulls == 0) return null;
        if (bytes.len < (length + 7) / 8 or length - bits.count(bytes, 0, length) != nulls) return error.InvalidArray;
        return bytes.ptr;
    }

    fn takeOffsets(cursor: *BatchCursor, length: usize, wide: bool) ReadError!struct { *const anyopaque, usize } {
        const bytes = try cursor.takeSlots(length + 1, if (wide) 8 else 4);
        const span = if (wide) arrow.spanOf(u64, std.mem.bytesAsSlice(u64, bytes)) else arrow.spanOf(u32, std.mem.bytesAsSlice(u32, bytes));
        return .{ bytes.ptr, (span orelse return error.InvalidArray)[1] };
    }
};

pub const FileReader = struct {
    allocator: std.mem.Allocator,
    source: *std.Io.Reader,
    stream: StreamReader,

    pub fn openBuffer(allocator: std.mem.Allocator, bytes: []const u8, options: ReaderOptions) ReadError!FileReader {
        const trailer = 4 + file_magic.len;
        if (bytes.len < 8 + trailer) return error.InvalidStream;
        if (!std.mem.startsWith(u8, bytes, file_magic) or !std.mem.endsWith(u8, bytes, file_magic)) return error.InvalidStream;
        const footer_end = bytes.len - trailer;
        const footer_length = std.mem.readInt(u32, bytes[footer_end..][0..4], .little);
        if (footer_length > footer_end - 8) return error.InvalidStream;
        const footer_start = footer_end - footer_length;
        const footer = try rootOf(bytes[footer_start..footer_end]);
        if ((try footer.table(1)) == null) return error.InvalidSchema;
        var messages: usize = 1;
        for (2..4) |blocks| if (try footer.vector(blocks)) |vector| {
            messages += vector.count;
        };
        const source = try allocator.create(std.Io.Reader);
        errdefer allocator.destroy(source);
        source.* = .fixed(bytes[8..footer_start]);
        return .{ .allocator = allocator, .source = source, .stream = try .open(allocator, source, options, messages) };
    }

    pub fn deinit(self: *FileReader) void {
        self.stream.deinit();
        self.allocator.destroy(self.source);
        self.* = undefined;
    }

    pub fn arrowSchema(self: *FileReader) ReadError!arrow.Schema {
        return self.stream.arrowSchema();
    }

    pub fn nextArray(self: *FileReader) ReadError!?arrow.Array {
        return self.stream.nextArray();
    }
};

pub fn exportStream(reader: StreamReader) error{OutOfMemory}!arrow.Stream {
    return arrow.exportSource(reader.allocator, reader);
}

pub fn exportFileStream(file: FileReader) error{OutOfMemory}!arrow.Stream {
    return arrow.exportSource(file.allocator, file);
}

fn exportFields(owner: *arrow.SchemaOwner, parent: *arrow.Schema, fields: []const Field) error{OutOfMemory}!void {
    if (fields.len == 0) return;
    const arena = owner.arena.allocator();
    const children = try arena.alloc(*arrow.Schema, fields.len);
    parent.n_children = @intCast(fields.len);
    parent.children = children.ptr;
    for (fields, children) |field, *child| {
        child.* = try arena.create(arrow.Schema);
        child.*.* = try owner.add(if (field.dictionary) |dictionary| dictionary.index.text else field.format.text, field.name);
        child.*.flags = 2 * @as(i64, @intFromBool(field.nullable));
        if (field.dictionary) |dictionary| {
            child.*.flags |= @intFromBool(dictionary.ordered);
            const values = try arena.create(arrow.Schema);
            values.* = try owner.add(field.format.text, "");
            child.*.dictionary = values;
            try exportFields(owner, values, field.children);
        } else {
            child.*.flags |= 4 * @as(i64, @intFromBool(field.keys_sorted));
            try exportFields(owner, child.*, field.children);
        }
    }
}

// --- Writer ---

pub const WriteError = error{ OutOfMemory, WriteFailed, InvalidState, InvalidArray, InvalidSchema, UnsupportedType, StreamFailed, Overflow, CompressionFailed, DictionaryReplacement };

pub const WriterOptions = struct {
    compression: ?BodyCodec = null,
};

const file_magic = "ARROW1";

pub const StreamWriter = struct {
    allocator: std.mem.Allocator,
    sink: *std.Io.Writer,
    arena: std.heap.ArenaAllocator,
    fields: []const Field,
    compression: ?BodyCodec,
    is_file: bool,
    position: u64 = 0,
    dictionary_blocks: std.ArrayList(Block) = .empty,
    record_blocks: std.ArrayList(Block) = .empty,
    written: std.ArrayList(WrittenDictionary) = .empty,
    state: enum { open, failed, finished } = .open,

    pub fn init(allocator: std.mem.Allocator, sink: *std.Io.Writer, schema: *const arrow.Schema, options: WriterOptions) WriteError!StreamWriter {
        return open(allocator, sink, schema, options, false);
    }

    fn open(allocator: std.mem.Allocator, sink: *std.Io.Writer, schema: *const arrow.Schema, options: WriterOptions, is_file: bool) WriteError!StreamWriter {
        var arena = std.heap.ArenaAllocator.init(allocator);
        const fields = fieldsOf(arena.allocator(), schema) catch |err| {
            arena.deinit();
            return err;
        };
        var self: StreamWriter = .{ .allocator = allocator, .sink = sink, .arena = arena, .fields = fields, .compression = options.compression, .is_file = is_file };
        errdefer self.deinit();
        if (is_file) try self.write(&.{ file_magic, &.{ 0, 0 } });
        const metadata = try messageOf(allocator, .schema, 0, writeSchema, .{fields});
        defer allocator.free(metadata);
        try self.emit(metadata, &.{});
        return self;
    }

    pub fn deinit(self: *StreamWriter) void {
        for (self.written.items) |item| self.allocator.free(item.values);
        inline for (.{ &self.dictionary_blocks, &self.record_blocks, &self.written }) |list| list.deinit(self.allocator);
        self.arena.deinit();
        self.* = undefined;
    }

    fn write(self: *StreamWriter, parts: []const []const u8) WriteError!void {
        for (parts) |part| {
            try self.sink.writeAll(part);
            self.position += part.len;
        }
    }

    fn emit(self: *StreamWriter, metadata: []const u8, pieces: []const []const u8) WriteError!void {
        const length = std.math.cast(u32, metadata.len) orelse return error.Overflow;
        try self.write(&.{ &littleBytes(continuation), &littleBytes(length), metadata });
        const zeros: [7]u8 = @splat(0);
        for (pieces) |piece| try self.write(&.{ piece, zeros[0 .. std.mem.alignForward(usize, piece.len, 8) - piece.len] });
    }

    pub fn writeArray(self: *StreamWriter, array: *const arrow.Array) WriteError!void {
        if (self.state != .open) return error.InvalidState;
        errdefer self.state = .failed;
        if (array.null_count > 0) return error.InvalidArray;
        const length = std.math.cast(usize, array.length) orelse return error.InvalidArray;
        const start = std.math.cast(usize, array.offset) orelse return error.InvalidArray;
        var layout: Layout = .{ .allocator = self.allocator };
        defer layout.deinit();
        try layout.addChildren(self.fields, array, start, length);
        for (layout.dictionaries.items) |pending| {
            var entries: Layout = .{ .allocator = self.allocator };
            defer entries.deinit();
            const count = std.math.cast(usize, pending.array.length) orelse return error.InvalidArray;
            try entries.add(&pending.field, pending.array, 0, count);
            if (entries.dictionaries.items.len != 0) return error.UnsupportedType;
            if (!self.is_file or try self.isNew(pending.id, count, entries.pieces.items)) try self.writeBatch(&entries, count, pending.id);
        }
        try self.writeBatch(&layout, length, null);
    }

    pub fn writeStream(self: *StreamWriter, stream: *arrow.Stream) WriteError!void {
        if (self.state != .open) return error.InvalidState;
        errdefer self.state = .failed;
        var schema = try arrow.schemaOf(stream);
        defer arrow.release(&schema);
        var scratch = std.heap.ArenaAllocator.init(self.allocator);
        defer scratch.deinit();
        if (!sameTypes(self.fields, try fieldsOf(scratch.allocator(), &schema))) return error.InvalidSchema;
        while (try arrow.nextOf(stream)) |next| {
            var array = next;
            defer arrow.release(&array);
            try self.writeArray(&array);
        }
    }

    pub fn finish(self: *StreamWriter) WriteError!void {
        if (self.state != .open) return error.InvalidState;
        errdefer self.state = .failed;
        try self.write(&.{ &littleBytes(continuation), &littleBytes(@as(u32, 0)) });
        if (self.is_file) {
            const footer = try footerOf(self.allocator, self.fields, self.dictionary_blocks.items, self.record_blocks.items);
            defer self.allocator.free(footer);
            const length = std.math.cast(u32, footer.len) orelse return error.Overflow;
            try self.write(&.{ footer, &littleBytes(length), file_magic });
        }
        try self.sink.flush();
        self.state = .finished;
    }

    fn writeBatch(self: *StreamWriter, layout: *Layout, length: usize, dictionary: ?i64) WriteError!void {
        if (self.compression) |codec| try layout.compress(codec);
        const spans = try self.allocator.alloc(Span, layout.pieces.items.len);
        defer self.allocator.free(spans);
        var size: usize = 0;
        for (layout.pieces.items, spans) |piece, *span| {
            span.* = .{ .offset = @intCast(size), .length = @intCast(piece.len) };
            size += std.mem.alignForward(usize, piece.len, 8);
        }
        const kind: HeaderKind = if (dictionary == null) .record_batch else .dictionary_batch;
        const metadata = try messageOf(self.allocator, kind, @intCast(size), writeBatchHeader, .{ layout, length, spans, self.compression, dictionary });
        defer self.allocator.free(metadata);
        const block: Block = .{ .offset = @intCast(self.position), .metadata_length = std.math.cast(i32, 8 + metadata.len) orelse return error.Overflow, .body_length = @intCast(size) };
        try self.emit(metadata, layout.pieces.items);
        if (self.is_file) try (if (dictionary == null) &self.record_blocks else &self.dictionary_blocks).append(self.allocator, block);
    }

    fn isNew(self: *StreamWriter, id: i64, length: usize, pieces: []const []const u8) WriteError!bool {
        var size: usize = 8;
        for (pieces) |piece| size += 8 + piece.len;
        var values: std.ArrayList(u8) = try .initCapacity(self.allocator, size);
        errdefer values.deinit(self.allocator);
        values.appendSliceAssumeCapacity(&littleBytes(@as(u64, length)));
        for (pieces) |piece| {
            values.appendSliceAssumeCapacity(&littleBytes(@as(u64, piece.len)));
            values.appendSliceAssumeCapacity(piece);
        }
        for (self.written.items) |item| if (item.id == id) {
            if (!std.mem.eql(u8, item.values, values.items)) return error.DictionaryReplacement;
            values.deinit(self.allocator);
            return false;
        };
        try self.written.append(self.allocator, .{ .id = id, .values = values.items });
        return true;
    }
};

fn littleBytes(value: anytype) [@sizeOf(@TypeOf(value))]u8 {
    return std.mem.toBytes(std.mem.nativeToLittle(@TypeOf(value), value));
}

pub const FileWriter = struct {
    inner: StreamWriter,

    pub fn init(allocator: std.mem.Allocator, sink: *std.Io.Writer, schema: *const arrow.Schema, options: WriterOptions) WriteError!FileWriter {
        return .{ .inner = try .open(allocator, sink, schema, options, true) };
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

const WrittenDictionary = struct { id: i64, values: []u8 };

const Pending = struct { id: i64, field: Field, array: *const arrow.Array };

const Layout = struct {
    allocator: std.mem.Allocator,
    nodes: std.ArrayList(Node) = .empty,
    pieces: std.ArrayList([]const u8) = .empty,
    variadic: std.ArrayList(Count) = .empty,
    dictionaries: std.ArrayList(Pending) = .empty,
    owned: std.ArrayList([]u8) = .empty,

    fn deinit(layout: *Layout) void {
        for (layout.owned.items) |bytes| layout.allocator.free(bytes);
        inline for (.{ &layout.nodes, &layout.pieces, &layout.variadic, &layout.dictionaries, &layout.owned }) |list| list.deinit(layout.allocator);
    }

    fn scratch(layout: *Layout, len: usize) error{OutOfMemory}![]u8 {
        try layout.owned.ensureUnusedCapacity(layout.allocator, 1);
        const bytes = try layout.allocator.alloc(u8, len);
        layout.owned.appendAssumeCapacity(bytes);
        return bytes;
    }

    fn addChildren(layout: *Layout, fields: []const Field, array: *const arrow.Array, from: usize, count: usize) WriteError!void {
        if (std.math.cast(usize, array.n_children) != fields.len) return error.InvalidArray;
        for (fields, 0..) |*field, i| try layout.add(field, (array.children orelse return error.InvalidArray)[i], from, count);
    }

    fn add(layout: *Layout, field: *const Field, array: *const arrow.Array, from: usize, count: usize) WriteError!void {
        const offset = std.math.cast(usize, array.offset) orelse return error.InvalidArray;
        const length = std.math.cast(usize, array.length) orelse return error.InvalidArray;
        const start = std.math.add(usize, from, offset) catch return error.Overflow;
        const stop = std.math.add(usize, start, count) catch return error.Overflow;
        if (from + count > length) return error.InvalidArray;
        _ = std.math.mul(usize, stop +| 1, @max(16, field.format.width)) catch return error.Overflow;
        const validity = arrow.bufferOf(array, 0);
        const whole = count == length and array.null_count >= 0;
        const nulls: usize = if (whole) @intCast(array.null_count) else if (validity) |bitmap| count - bits.count(bitmap[0 .. (stop + 7) / 8], start, count) else 0;
        if (nulls > count) return error.InvalidArray;
        try layout.nodes.append(layout.allocator, .{ .length = @intCast(count), .null_count = @intCast(nulls) });
        try layout.pushBits(validity, start, if (nulls == 0) 0 else count);
        if (field.dictionary) |dictionary| {
            try layout.pushSlots(array, start, count, dictionary.index.width);
            var values = field.*;
            values.dictionary = null;
            return layout.dictionaries.append(layout.allocator, .{ .id = dictionary.id, .field = values, .array = array.dictionary orelse return error.InvalidArray });
        }
        switch (field.format.store) {
            .boolean => try layout.pushBits(arrow.bufferOf(array, 1), start, count),
            .fixed => try layout.pushSlots(array, start, count, field.format.width),
            .var32, .var64 => {
                const first, const end = try layout.pushOffsets(array, start, count, field.format.store == .var64);
                const data = arrow.bufferOf(array, 2);
                if (data == null and first < end) return error.InvalidArray;
                try layout.push(if (first == end) &.{} else data.?[first..end]);
            },
            .view => try layout.pushViews(array, start, count),
            .list32, .list64 => {
                const first, const end = try layout.pushOffsets(array, start, count, field.format.store == .list64);
                try layout.addChildren(field.children, array, first, end - first);
            },
            .structure => try layout.addChildren(field.children, array, start, count),
        }
    }

    fn push(layout: *Layout, piece: []const u8) error{OutOfMemory}!void {
        try layout.pieces.append(layout.allocator, piece);
    }

    fn pushSlots(layout: *Layout, array: *const arrow.Array, start: usize, count: usize, width: usize) WriteError!void {
        if (count == 0) return layout.push(&.{});
        const slots = arrow.bufferOf(array, 1) orelse return error.InvalidArray;
        try layout.push(slots[start * width ..][0 .. count * width]);
    }

    fn pushBits(layout: *Layout, bitmap: ?[*]const u8, start: usize, count: usize) WriteError!void {
        if (count == 0) return layout.push(&.{});
        const known = (bitmap orelse return error.InvalidArray)[0 .. (start + count + 7) / 8];
        if (start % 8 == 0) return layout.push(known[start / 8 ..]);
        const moved = try layout.scratch((count + 7) / 8);
        @memset(moved, 0);
        bits.copy(moved, 0, known, start, count);
        try layout.push(moved);
    }

    fn pushOffsets(layout: *Layout, array: *const arrow.Array, start: usize, count: usize, wide: bool) WriteError![2]usize {
        return if (wide) layout.pushOffsetsOf(u64, array, start, count) else layout.pushOffsetsOf(u32, array, start, count);
    }

    fn pushOffsetsOf(layout: *Layout, comptime Offset: type, array: *const arrow.Array, start: usize, count: usize) WriteError![2]usize {
        const none = [_]Offset{0};
        const offsets: []align(1) const Offset = if (arrow.offsetsOf(Offset, array)) |known| known[start..][0 .. count + 1] else if (count == 0) &none else return error.InvalidArray;
        const span = arrow.spanOf(Offset, offsets) orelse return error.InvalidArray;
        if (span[0] == 0 and arrow.offsetsOf(Offset, array) != null) {
            try layout.push(std.mem.sliceAsBytes(offsets));
            return span;
        }
        const moved = try layout.scratch(offsets.len * @sizeOf(Offset));
        for (std.mem.bytesAsSlice(Offset, moved), offsets) |*out, offset| out.* = offset - offsets[0];
        try layout.push(moved);
        return span;
    }

    fn pushViews(layout: *Layout, array: *const arrow.Array, start: usize, count: usize) WriteError!void {
        if (array.n_buffers < 3) return error.InvalidArray;
        const sizes = try arrow.viewSizes(array);
        try layout.pushSlots(array, start, count, arrow.view_bytes);
        try arrow.checkViews(layout.pieces.getLast(), sizes);
        for (sizes, 2..) |size, i| {
            const length = std.math.cast(usize, size) orelse return error.InvalidArray;
            try layout.push(if (length == 0) &.{} else (arrow.bufferOf(array, i) orelse return error.InvalidArray)[0..length]);
        }
        try layout.variadic.append(layout.allocator, .{ .count = @intCast(sizes.len) });
    }

    fn compress(layout: *Layout, codec: BodyCodec) WriteError!void {
        for (layout.pieces.items) |*piece| if (piece.len > 0) {
            const out = try layout.scratch(8 + @max(compressBound(codec, piece.len), piece.len));
            const size = compressInto(codec, out[8..], piece.*) orelse piece.len;
            const shrinks = size < piece.len;
            if (!shrinks) @memcpy(out[8..][0..piece.len], piece.*);
            out[0..8].* = littleBytes(if (shrinks) @as(i64, @intCast(piece.len)) else stored_plain);
            piece.* = out[0 .. 8 + if (shrinks) size else piece.len];
        };
    }
};

// --- Types ---

const max_depth = 64;

const FormatError = error{ UnsupportedType, InvalidSchema };

const TypeId = enum(u8) {
    null = 1,
    int = 2,
    floating_point = 3,
    binary = 4,
    utf8 = 5,
    bool = 6,
    decimal = 7,
    date = 8,
    time = 9,
    timestamp = 10,
    list = 12,
    struct_ = 13,
    fixed_size_binary = 15,
    map = 17,
    large_binary = 19,
    large_utf8 = 20,
    large_list = 21,
    binary_view = 23,
    utf8_view = 24,
};

const Store = enum { boolean, fixed, var32, var64, view, list32, list64, structure };

const Format = struct {
    text: []const u8,
    id: TypeId,
    store: Store = .fixed,
    width: usize = 0,
    code: u16 = 0,
    precision: i32 = 0,
    scale: i32 = 0,

    fn same(a: Format, b: Format) bool {
        if (a.id == .decimal and b.id == .decimal) return a.precision == b.precision and a.scale == b.scale and a.width == b.width;
        return std.mem.eql(u8, a.text, b.text);
    }
};

const formats = [_]Format{
    .{ .text = "b", .id = .bool, .store = .boolean },
    .{ .text = "c", .id = .int, .width = 1, .code = 1 },
    .{ .text = "C", .id = .int, .width = 1 },
    .{ .text = "s", .id = .int, .width = 2, .code = 1 },
    .{ .text = "S", .id = .int, .width = 2 },
    .{ .text = "i", .id = .int, .width = 4, .code = 1 },
    .{ .text = "I", .id = .int, .width = 4 },
    .{ .text = "l", .id = .int, .width = 8, .code = 1 },
    .{ .text = "L", .id = .int, .width = 8 },
    .{ .text = "e", .id = .floating_point, .width = 2, .code = 0 },
    .{ .text = "f", .id = .floating_point, .width = 4, .code = 1 },
    .{ .text = "g", .id = .floating_point, .width = 8, .code = 2 },
    .{ .text = "tdD", .id = .date, .width = 4, .code = 0 },
    .{ .text = "tdm", .id = .date, .width = 8, .code = 1 },
    .{ .text = "tts", .id = .time, .width = 4, .code = 0 },
    .{ .text = "ttm", .id = .time, .width = 4, .code = 1 },
    .{ .text = "ttu", .id = .time, .width = 8, .code = 2 },
    .{ .text = "ttn", .id = .time, .width = 8, .code = 3 },
    .{ .text = "z", .id = .binary, .store = .var32 },
    .{ .text = "u", .id = .utf8, .store = .var32 },
    .{ .text = "Z", .id = .large_binary, .store = .var64 },
    .{ .text = "U", .id = .large_utf8, .store = .var64 },
    .{ .text = "vz", .id = .binary_view, .store = .view },
    .{ .text = "vu", .id = .utf8_view, .store = .view },
    .{ .text = "+l", .id = .list, .store = .list32 },
    .{ .text = "+m", .id = .map, .store = .list32 },
    .{ .text = "+L", .id = .large_list, .store = .list64 },
    .{ .text = "+s", .id = .struct_, .store = .structure },
};

const units = "smun";

fn formatOf(text: []const u8) FormatError!Format {
    for (formats) |known| if (std.mem.eql(u8, known.text, text)) return known;
    if (std.mem.startsWith(u8, text, "w:")) {
        const width = std.fmt.parseInt(i32, text[2..], 10) catch return error.InvalidSchema;
        return if (width <= 0) error.InvalidSchema else .{ .text = text, .id = .fixed_size_binary, .width = @intCast(width) };
    }
    if (std.mem.startsWith(u8, text, "d:")) {
        var numbers = [_]i32{ 0, 0, 128 };
        var parts = std.mem.splitScalar(u8, text[2..], ',');
        var count: usize = 0;
        while (parts.next()) |part| : (count += 1) {
            if (count == numbers.len) return error.InvalidSchema;
            numbers[count] = std.fmt.parseInt(i32, part, 10) catch return error.InvalidSchema;
        }
        return if (count < 2) error.InvalidSchema else decimalOf(text, numbers);
    }
    if (text.len >= 4 and std.mem.startsWith(u8, text, "ts") and text[3] == ':') {
        const unit = std.mem.indexOfScalar(u8, units, text[2]) orelse return error.InvalidSchema;
        return .{ .text = text, .id = .timestamp, .width = 8, .code = @intCast(unit) };
    }
    return error.UnsupportedType;
}

fn decimalOf(text: []const u8, numbers: [3]i32) FormatError!Format {
    const precision, const scale, const size = numbers;
    const most: i32 = switch (size) {
        128 => 38,
        256 => 76,
        else => return error.UnsupportedType,
    };
    if (precision < 1 or precision > most) return error.InvalidSchema;
    return .{ .text = text, .id = .decimal, .width = @intCast(@divExact(size, 8)), .precision = precision, .scale = scale };
}

const Dictionary = struct { id: i64, index: Format, ordered: bool };

const Field = struct {
    name: []const u8 = "",
    nullable: bool = false,
    format: Format,
    keys_sorted: bool = false,
    dictionary: ?Dictionary = null,
    children: []const Field = &.{},

    fn check(field: Field) error{InvalidSchema}!Field {
        const fits = switch (field.format.store) {
            .list32, .list64 => field.children.len == 1,
            .structure => true,
            else => field.children.len == 0,
        };
        return if (fits) field else error.InvalidSchema;
    }
};

fn fieldsOf(arena: std.mem.Allocator, schema: *const arrow.Schema) WriteError![]Field {
    const format = std.mem.span(schema.format orelse return error.InvalidSchema);
    if (!std.mem.eql(u8, format, "+s") or schema.dictionary != null) return error.InvalidSchema;
    var next_id: i64 = 0;
    return childFields(arena, schema, &next_id, 0);
}

fn childFields(arena: std.mem.Allocator, schema: *const arrow.Schema, next_id: *i64, depth: usize) WriteError![]Field {
    if (depth > max_depth) return error.UnsupportedType;
    const count = std.math.cast(usize, schema.n_children) orelse return error.InvalidSchema;
    const fields = try arena.alloc(Field, count);
    for (fields, 0..) |*field, i| {
        const child = (schema.children orelse return error.InvalidSchema)[i];
        const values = child.dictionary orelse child;
        if (values != child and values.dictionary != null) return error.UnsupportedType;
        const format = try arena.dupe(u8, std.mem.span(values.format orelse return error.InvalidSchema));
        field.* = .{
            .name = if (child.name) |name| try arena.dupe(u8, std.mem.span(name)) else "",
            .nullable = child.flags & 2 != 0,
            .format = try formatOf(format),
            .keys_sorted = values == child and child.flags & 4 != 0,
        };
        if (values != child) {
            const index = try formatOf(std.mem.span(child.format orelse return error.InvalidSchema));
            if (index.id != .int) return error.InvalidSchema;
            field.dictionary = .{ .id = next_id.*, .index = index, .ordered = child.flags & 1 != 0 };
            next_id.* += 1;
        }
        field.children = try childFields(arena, values, next_id, depth + 1);
        field.* = try field.check();
    }
    return fields;
}

fn sameTypes(a: []const Field, b: []const Field) bool {
    if (a.len != b.len) return false;
    for (a, b) |x, y| {
        if (!x.format.same(y.format) or !sameTypes(x.children, y.children)) return false;
        if (x.format.id == .map and x.keys_sorted != y.keys_sorted) return false;
        if ((x.dictionary == null) != (y.dictionary == null)) return false;
        const mine = x.dictionary orelse continue;
        const other = y.dictionary.?;
        if (mine.id != other.id or mine.ordered != other.ordered or !mine.index.same(other.index)) return false;
    }
    return true;
}

// --- Messages ---

const metadata_version = 4;
const oldest_metadata_version = 3;

const HeaderKind = enum(u8) { none = 0, schema = 1, dictionary_batch = 2, record_batch = 3 };

const Node = struct { length: i64, null_count: i64 };

const Count = struct { count: i64 };

const Block = struct { offset: i64, metadata_length: i64, body_length: i64 };

const Span = struct {
    offset: i64,
    length: i64,

    fn of(span: Span, bytes: []const u8) ?[]const u8 {
        const offset = std.math.cast(usize, span.offset) orelse return null;
        const length = std.math.cast(usize, span.length) orelse return null;
        return if (offset > bytes.len or length > bytes.len - offset) null else bytes[offset..][0..length];
    }
};

fn messageOf(allocator: std.mem.Allocator, kind: HeaderKind, body_length: i64, comptime write_header: anytype, args: anytype) BuildError![]u8 {
    var builder: Builder = .{ .allocator = allocator };
    defer builder.deinit();
    const header = try @call(.auto, write_header, .{&builder} ++ args);
    return builder.finish(try builder.table(&.{ .{ .i16 = metadata_version }, .{ .u8 = compat.enumToInt(kind) }, .{ .ref = header }, .{ .i64 = body_length } }));
}

fn footerOf(allocator: std.mem.Allocator, fields: []const Field, dictionaries: []const Block, records: []const Block) BuildError![]u8 {
    var builder: Builder = .{ .allocator = allocator };
    defer builder.deinit();
    const schema = try writeSchema(&builder, fields);
    const dictionary_blocks = try builder.structs(Block, dictionaries);
    const record_blocks = try builder.structs(Block, records);
    return builder.finish(try builder.table(&.{ .{ .i16 = metadata_version }, .{ .ref = schema }, .{ .ref = dictionary_blocks }, .{ .ref = record_blocks } }));
}

fn writeSchema(builder: *Builder, fields: []const Field) BuildError!usize {
    const marks = try writeFields(builder, fields);
    defer builder.allocator.free(marks);
    return builder.table(&.{ .none, .{ .ref = try builder.references(marks) } });
}

fn writeFields(builder: *Builder, fields: []const Field) BuildError![]usize {
    const marks = try builder.allocator.alloc(usize, fields.len);
    errdefer builder.allocator.free(marks);
    for (fields, marks) |field, *mark| mark.* = try writeField(builder, field);
    return marks;
}

fn writeField(builder: *Builder, field: Field) BuildError!usize {
    const children = try writeFields(builder, field.children);
    defer builder.allocator.free(children);
    const name = try builder.string(field.name);
    const values = try writeType(builder, field.format, field.keys_sorted);
    const encoding: Value = if (field.dictionary) |dictionary| .{ .ref = try builder.table(&.{ .{ .i64 = dictionary.id }, .{ .ref = try writeType(builder, dictionary.index, false) }, .{ .u8 = @intFromBool(dictionary.ordered) } }) } else .none;
    const child_fields: Value = if (children.len == 0) .none else .{ .ref = try builder.references(children) };
    return builder.table(&.{ .{ .ref = name }, .{ .u8 = @intFromBool(field.nullable) }, .{ .u8 = compat.enumToInt(field.format.id) }, .{ .ref = values }, encoding, child_fields });
}

fn writeType(builder: *Builder, format: Format, keys_sorted: bool) BuildError!usize {
    const code: Value = .{ .i16 = @intCast(format.code) };
    const size: Value = .{ .i32 = @intCast(if (format.id == .fixed_size_binary) format.width else 8 * format.width) };
    return switch (format.id) {
        .int => builder.table(&.{ size, .{ .u8 = @intCast(format.code) } }),
        .floating_point, .date => builder.table(&.{code}),
        .time => builder.table(&.{ code, size }),
        .timestamp => builder.table(&.{ code, .{ .ref = try builder.string(format.text[4..]) } }),
        .decimal => builder.table(&.{ .{ .i32 = format.precision }, .{ .i32 = format.scale }, size }),
        .fixed_size_binary => builder.table(&.{size}),
        .map => builder.table(&.{.{ .u8 = @intFromBool(keys_sorted) }}),
        else => builder.table(&.{}),
    };
}

fn writeBatchHeader(builder: *Builder, layout: *const Layout, length: usize, spans: []const Span, codec: ?BodyCodec, dictionary: ?i64) BuildError!usize {
    const nodes = try builder.structs(Node, layout.nodes.items);
    const buffers = try builder.structs(Span, spans);
    const compression: Value = if (codec) |known| .{ .ref = try builder.table(&.{ .{ .u8 = compat.enumToInt(known) }, .{ .u8 = 0 } }) } else .none;
    const variadic = try builder.structs(Count, layout.variadic.items);
    const batch = try builder.table(&.{ .{ .i64 = @intCast(length) }, .{ .ref = nodes }, .{ .ref = buffers }, compression, .{ .ref = variadic } });
    return if (dictionary) |id| builder.table(&.{ .{ .i64 = id }, .{ .ref = batch }, .none }) else batch;
}

const DecodeError = ParseError || FormatError || error{OutOfMemory};

const Message = struct { kind: HeaderKind, header: Table, body_length: i64 };

fn readMessage(bytes: []const u8) DecodeError!Message {
    const root = try rootOf(bytes);
    const kind = std.enums.fromInt(HeaderKind, try root.scalar(u8, 1, 0)) orelse return error.UnsupportedType;
    const header = (try root.table(2)) orelse return error.InvalidSchema;
    const body_length = try root.scalar(i64, 3, 0);
    if (kind == .none or body_length < 0) return error.InvalidSchema;
    return .{ .kind = kind, .header = header, .body_length = body_length };
}

fn rootOf(bytes: []const u8) DecodeError!Table {
    const root: Table = try .at(bytes, try readAt(u32, bytes, 0));
    const version = try root.scalar(i16, 0, 0);
    return if (version < oldest_metadata_version or version > metadata_version) error.UnsupportedType else root;
}

fn readSchema(arena: std.mem.Allocator, header: Table) DecodeError![]Field {
    return readFields(arena, (try header.vector(1)) orelse return error.InvalidSchema, 0);
}

fn readFields(arena: std.mem.Allocator, vector: Vector, depth: usize) DecodeError![]Field {
    if (depth > max_depth) return error.UnsupportedType;
    try vector.requireExtent(4);
    const fields = try arena.alloc(Field, vector.count);
    for (fields, 0..) |*field, i| {
        const table = try vector.table(i);
        const id = std.enums.fromInt(TypeId, try table.scalar(u8, 2, 0)) orelse return error.UnsupportedType;
        const values = (try table.table(3)) orelse return error.InvalidSchema;
        field.* = .{
            .name = try arena.dupe(u8, (try table.string(0)) orelse ""),
            .nullable = (try table.scalar(u8, 1, 0)) != 0,
            .format = try readType(arena, id, values),
            .keys_sorted = id == .map and (try values.scalar(u8, 0, 0)) != 0,
        };
        if (try table.table(4)) |encoding| {
            const index = try readType(arena, .int, (try encoding.table(1)) orelse return error.InvalidSchema);
            field.dictionary = .{ .id = try encoding.scalar(i64, 0, 0), .index = index, .ordered = (try encoding.scalar(u8, 2, 0)) != 0 };
        }
        if (try table.vector(5)) |children| field.children = try readFields(arena, children, depth + 1);
        field.* = try field.check();
    }
    return fields;
}

fn readType(arena: std.mem.Allocator, id: TypeId, table: Table) DecodeError!Format {
    var code: u16 = 0;
    var size: ?i32 = null;
    switch (id) {
        .int => {
            size = try table.scalar(i32, 0, 0);
            code = @intFromBool((try table.scalar(u8, 1, 0)) != 0);
        },
        .floating_point => code = try table.scalar(u16, 0, 0),
        .date => code = try table.scalar(u16, 0, 1),
        .time => {
            code = try table.scalar(u16, 0, 1);
            size = try table.scalar(i32, 1, 32);
        },
        .timestamp => {
            code = try table.scalar(u16, 0, 0);
            if (code >= units.len) return error.UnsupportedType;
            return formatOf(try std.fmt.allocPrint(arena, "ts{c}:{s}", .{ units[code], (try table.string(1)) orelse "" }));
        },
        .fixed_size_binary => return formatOf(try std.fmt.allocPrint(arena, "w:{d}", .{try table.scalar(i32, 0, 0)})),
        .decimal => {
            const numbers = [_]i32{ try table.scalar(i32, 0, 0), try table.scalar(i32, 1, 0), try table.scalar(i32, 2, 128) };
            const wide = if (numbers[2] == 256) ",256" else "";
            return decimalOf(try std.fmt.allocPrint(arena, "d:{d},{d}{s}", .{ numbers[0], numbers[1], wide }), numbers);
        },
        else => {},
    }
    for (formats) |known| if (known.id == id and known.code == code) {
        if (size == null or 8 * known.width == size.?) return known;
        if (id == .time) return error.InvalidSchema;
    };
    return error.UnsupportedType;
}

// --- Flatbuffers ---

const BuildError = error{ OutOfMemory, Overflow };
const ParseError = error{InvalidFlatbuffer};

const max_fields = 8;

const Value = union(enum) {
    none,
    u8: u8,
    i16: i16,
    i32: i32,
    i64: i64,
    ref: usize,
};

const Builder = struct {
    allocator: std.mem.Allocator,
    reversed: std.ArrayList(u8) = .empty,

    fn deinit(builder: *Builder) void {
        builder.reversed.deinit(builder.allocator);
    }

    fn append(builder: *Builder, bytes: []const u8) error{OutOfMemory}!usize {
        const reversed = try builder.reversed.addManyAsSlice(builder.allocator, bytes.len);
        for (reversed, 1..) |*byte, back| byte.* = bytes[bytes.len - back];
        return builder.reversed.items.len;
    }

    fn pad(builder: *Builder, alignment: usize, size: usize) error{OutOfMemory}!void {
        const end = builder.reversed.items.len + size;
        try builder.reversed.appendNTimes(builder.allocator, 0, std.mem.alignForward(usize, end, alignment) - end);
    }

    fn scalar(builder: *Builder, value: anytype) error{OutOfMemory}!usize {
        const bytes = littleBytes(value);
        try builder.pad(bytes.len, bytes.len);
        return builder.append(&bytes);
    }

    fn reference(builder: *Builder, target: usize) BuildError!usize {
        try builder.pad(4, 4);
        return builder.scalar(std.math.cast(u32, builder.reversed.items.len + 4 - target) orelse return error.Overflow);
    }

    fn string(builder: *Builder, text: []const u8) BuildError!usize {
        const length = std.math.cast(u32, text.len) orelse return error.Overflow;
        try builder.pad(4, text.len + 1);
        _ = try builder.append(&.{0});
        _ = try builder.append(text);
        return builder.scalar(length);
    }

    fn table(builder: *Builder, values: []const Value) BuildError!usize {
        var ends: [max_fields]usize = @splat(0);
        var i = values.len;
        while (i > 0) {
            i -= 1;
            ends[i] = switch (values[i]) {
                .none => 0,
                .ref => |target| try builder.reference(target),
                inline else => |value| try builder.scalar(value),
            };
        }
        const mark = try builder.scalar(@as(i32, 0));
        var size: usize = 4;
        for (values, ends[0..values.len]) |value, end| size = @max(size, switch (value) {
            .none => 0,
            .ref => mark - end + 4,
            inline else => |known| mark - end + @sizeOf(@TypeOf(known)),
        });
        const vtable_size = 2 * (values.len + 2);
        try builder.pad(2, vtable_size);
        i = values.len;
        while (i > 0) {
            i -= 1;
            _ = try builder.scalar(if (ends[i] == 0) 0 else std.math.cast(u16, mark - ends[i]) orelse return error.Overflow);
        }
        _ = try builder.scalar(std.math.cast(u16, size) orelse return error.Overflow);
        const vtable = try builder.scalar(@as(u16, @intCast(vtable_size)));
        const distance = littleBytes(std.math.cast(i32, vtable - mark) orelse return error.Overflow);
        for (distance, 1..) |byte, back| builder.reversed.items[mark - back] = byte;
        return mark;
    }

    fn structs(builder: *Builder, comptime T: type, items: []const T) BuildError!usize {
        const fields = @typeInfo(T).@"struct".fields;
        try builder.pad(8, std.math.mul(usize, items.len, 8 * fields.len) catch return error.Overflow);
        var i = items.len;
        while (i > 0) {
            i -= 1;
            inline for (1..fields.len + 1) |back| _ = try builder.scalar(@as(i64, @field(items[i], fields[fields.len - back].name)));
        }
        return builder.scalar(std.math.cast(u32, items.len) orelse return error.Overflow);
    }

    fn references(builder: *Builder, targets: []const usize) BuildError!usize {
        var i = targets.len;
        while (i > 0) {
            i -= 1;
            _ = try builder.reference(targets[i]);
        }
        return builder.scalar(std.math.cast(u32, targets.len) orelse return error.Overflow);
    }

    fn finish(builder: *Builder, root: usize) BuildError![]u8 {
        try builder.pad(8, 4);
        const size = try builder.reference(root);
        const out = try builder.allocator.alloc(u8, size);
        for (out, 1..) |*byte, back| byte.* = builder.reversed.items[size - back];
        return out;
    }
};

const Table = struct {
    bytes: []const u8,
    pos: usize,
    vtable: []const u8,
    size: usize,

    fn at(bytes: []const u8, pos: usize) ParseError!Table {
        const vtable = std.math.cast(usize, @as(isize, @intCast(pos)) - try readAt(i32, bytes, pos)) orelse return error.InvalidFlatbuffer;
        const vtable_size = try readAt(u16, bytes, vtable);
        const size = try readAt(u16, bytes, vtable + 2);
        if (vtable_size < 4 or vtable_size % 2 != 0 or size < 4) return error.InvalidFlatbuffer;
        _ = try sliceAt(bytes, pos, size);
        return .{ .bytes = bytes, .pos = pos, .vtable = try sliceAt(bytes, vtable, vtable_size), .size = size };
    }

    fn place(self: Table, id: usize, size: usize) ParseError!?usize {
        const entry = 4 + 2 * id;
        if (entry + 2 > self.vtable.len) return null;
        const offset = try readAt(u16, self.vtable, entry);
        if (offset == 0) return null;
        return if (offset + size > self.size) error.InvalidFlatbuffer else self.pos + offset;
    }

    fn scalar(self: Table, comptime T: type, id: usize, default: T) ParseError!T {
        return readAt(T, self.bytes, (try self.place(id, @sizeOf(T))) orelse return default);
    }

    fn follow(self: Table, id: usize) ParseError!?usize {
        return try followReference(self.bytes, (try self.place(id, 4)) orelse return null);
    }

    fn table(self: Table, id: usize) ParseError!?Table {
        return try .at(self.bytes, (try self.follow(id)) orelse return null);
    }

    fn string(self: Table, id: usize) ParseError!?[]const u8 {
        const known = (try self.vector(id)) orelse return null;
        return try sliceAt(known.bytes, known.start, known.count);
    }

    fn vector(self: Table, id: usize) ParseError!?Vector {
        const start = (try self.follow(id)) orelse return null;
        return .{ .bytes = self.bytes, .start = start + 4, .count = try readAt(u32, self.bytes, start) };
    }
};

const Vector = struct {
    bytes: []const u8,
    start: usize,
    count: usize,

    fn requireExtent(self: Vector, size: usize) ParseError!void {
        _ = try sliceAt(self.bytes, self.start, std.math.mul(usize, self.count, size) catch return error.InvalidFlatbuffer);
    }

    fn table(self: Vector, index: usize) ParseError!Table {
        return .at(self.bytes, try followReference(self.bytes, self.start + 4 * index));
    }
};

fn readStructs(comptime T: type, allocator: std.mem.Allocator, vector: Vector) (ParseError || error{OutOfMemory})![]T {
    const fields = @typeInfo(T).@"struct".fields;
    try vector.requireExtent(8 * fields.len);
    const items = try allocator.alloc(T, vector.count);
    for (items, 0..) |*item, i| inline for (fields, 0..) |field, k| {
        @field(item, field.name) = std.mem.readInt(i64, vector.bytes[vector.start + 8 * (fields.len * i + k) ..][0..8], .little);
    };
    return items;
}

fn followReference(bytes: []const u8, pos: usize) ParseError!usize {
    const distance = try readAt(u32, bytes, pos);
    return if (distance == 0 or distance >= bytes.len - pos) error.InvalidFlatbuffer else pos + distance;
}

fn readAt(comptime T: type, bytes: []const u8, pos: usize) ParseError!T {
    const known = try sliceAt(bytes, pos, @sizeOf(T));
    return std.mem.readInt(T, known[0..@sizeOf(T)], .little);
}

fn sliceAt(bytes: []const u8, pos: usize, length: usize) ParseError![]const u8 {
    return if (pos > bytes.len or length > bytes.len - pos) error.InvalidFlatbuffer else bytes[pos..][0..length];
}

// --- Body compression ---

pub const BodyCodec = enum(u8) { lz4_frame = 0, zstd = 1 };

const BodyError = error{ OutOfMemory, InvalidBody, BodyTooLarge };

const zstd_level = 1;

const stored_plain: i64 = -1;

fn compressBound(codec: BodyCodec, length: usize) usize {
    return switch (codec) {
        .zstd => codec_mod.ZSTD_compressBound(length),
        .lz4_frame => codec_mod.LZ4F_compressFrameBound(length, null),
    };
}

fn compressInto(codec: BodyCodec, out: []u8, bytes: []const u8) ?usize {
    switch (codec) {
        .zstd => {
            const size = codec_mod.ZSTD_compress(out.ptr, out.len, bytes.ptr, bytes.len, zstd_level);
            return if (codec_mod.ZSTD_isError(size) != 0) null else size;
        },
        .lz4_frame => {
            const size = codec_mod.LZ4F_compressFrame(out.ptr, out.len, bytes.ptr, bytes.len, null);
            return if (codec_mod.LZ4F_isError(size) != 0) null else size;
        },
    }
}

fn decompressInto(codec: BodyCodec, out: []u8, bytes: []const u8) BodyError!void {
    if (codec == .zstd) return if (codec_mod.ZSTD_decompress(out.ptr, out.len, bytes.ptr, bytes.len) != out.len) error.InvalidBody;
    var context: ?*anyopaque = null;
    if (codec_mod.LZ4F_createDecompressionContext(&context, codec_mod.lz4f_version) != 0) return error.OutOfMemory;
    defer _ = codec_mod.LZ4F_freeDecompressionContext(context);
    var written: usize = 0;
    var consumed: usize = 0;
    var ended = false;
    while (!ended) {
        var out_size = out.len - written;
        var in_size = bytes.len - consumed;
        const hint = codec_mod.LZ4F_decompress(context, out[written..].ptr, &out_size, bytes[consumed..].ptr, &in_size, null);
        written += out_size;
        consumed += in_size;
        ended = hint == 0;
        if (codec_mod.LZ4F_isError(hint) != 0 or (!ended and out_size == 0 and in_size == 0)) return error.InvalidBody;
    }
    if (written != out.len or consumed != bytes.len) return error.InvalidBody;
}

fn decodeBody(allocator: std.mem.Allocator, codec: BodyCodec, body: []const u8, spans: []Span, most_bytes: usize) BodyError![]align(8) u8 {
    var total: usize = 0;
    for (spans) |span| {
        const stored = try Stored.of(span, body);
        if (stored.length > 0) total = std.mem.alignForward(usize, total, 8) +| stored.length;
        if (total > most_bytes) return error.BodyTooLarge;
    }
    const decoded = try allocator.alignedAlloc(u8, .@"8", total);
    errdefer allocator.free(decoded);
    var end: usize = 0;
    for (spans) |*span| {
        const stored = try Stored.of(span.*, body);
        const start = if (stored.length == 0) 0 else std.mem.alignForward(usize, end, 8);
        const out = decoded[start..][0..stored.length];
        if (stored.length > 0) {
            if (stored.plain) @memcpy(out, stored.bytes) else try decompressInto(codec, out, stored.bytes);
            end = start + stored.length;
        }
        span.* = .{ .offset = @intCast(start), .length = @intCast(stored.length) };
    }
    return decoded;
}

const Stored = struct {
    bytes: []const u8 = &.{},
    length: usize = 0,
    plain: bool = true,

    fn of(span: Span, body: []const u8) error{InvalidBody}!Stored {
        const bytes = span.of(body) orelse return error.InvalidBody;
        if (bytes.len == 0) return .{};
        if (bytes.len < 8) return error.InvalidBody;
        const length = std.mem.readInt(i64, bytes[0..8], .little);
        if (length == stored_plain) return .{ .bytes = bytes[8..], .length = bytes.len - 8 };
        return .{ .bytes = bytes[8..], .length = std.math.cast(usize, length) orelse return error.InvalidBody, .plain = false };
    }
};

// --- Tests ---

const gpa = std.testing.allocator;

fn writeDelta(builder: *Builder) BuildError!usize {
    const none = try builder.references(&.{});
    const batch = try builder.table(&.{ .{ .i64 = 0 }, .{ .ref = none }, .{ .ref = none } });
    return builder.table(&.{ .{ .i64 = 0 }, .{ .ref = batch }, .{ .u8 = 1 } });
}

test "[failure] - [IPC reader]: a delta dictionary batch is refused by name" {
    const fields = [_]Field{.{ .name = "s", .nullable = true, .format = try formatOf("u"), .dictionary = .{ .id = 0, .index = try formatOf("i"), .ordered = false } }};
    const schema = try messageOf(gpa, .schema, 0, writeSchema, .{&fields});
    defer gpa.free(schema);
    const delta = try messageOf(gpa, .dictionary_batch, 0, writeDelta, .{});
    defer gpa.free(delta);
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(gpa);
    for ([_][]const u8{ schema, delta }) |metadata| {
        try bytes.appendSlice(gpa, &littleBytes(continuation));
        try bytes.appendSlice(gpa, &littleBytes(@as(u32, @intCast(metadata.len))));
        try bytes.appendSlice(gpa, metadata);
    }
    var source: std.Io.Reader = .fixed(bytes.items);
    var reader = try StreamReader.init(gpa, &source, .{});
    defer reader.deinit();
    try std.testing.expectError(error.UnsupportedType, reader.nextArray());
}

test "[unit] - [format]: every type keeps its C Data format through the schema message" {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    var texts: std.ArrayList([]const u8) = .empty;
    for (formats) |known| try texts.append(arena.allocator(), known.text);
    try texts.appendSlice(arena.allocator(), &.{ "tss:", "tsm:UTC", "tsu:", "tsn:Europe/Paris", "w:16", "d:38,9", "d:3,-2", "d:76,2,256" });
    for (texts.items) |text| {
        const format = try formatOf(text);
        var builder: Builder = .{ .allocator = gpa };
        defer builder.deinit();
        const values = try writeType(&builder, format, false);
        const bytes = try builder.finish(values);
        defer gpa.free(bytes);
        const read = try readType(arena.allocator(), format.id, try .at(bytes, try readAt(u32, bytes, 0)));
        try std.testing.expectEqualStrings(text, read.text);
        try std.testing.expectEqual(format.width, read.width);
        try std.testing.expectEqual(format.store, read.store);
    }
}

test "[failure] - [format]: unknown and invalid formats are named errors" {
    for ([_][]const u8{ "", "n", "+w:4", "d:38,2,64" }) |text| try std.testing.expectError(error.UnsupportedType, formatOf(text));
    for ([_][]const u8{ "w:0", "w:", "d:39,2", "d:9", "d:9,2,128,1", "tsx:UTC" }) |text| try std.testing.expectError(error.InvalidSchema, formatOf(text));
}

fn schemaWith(id: u8, child_count: usize) ![]u8 {
    var builder: Builder = .{ .allocator = gpa };
    defer builder.deinit();
    const name = try builder.string("value");
    const values = try builder.table(&.{});
    const child = try builder.table(&.{ .{ .ref = name }, .{ .u8 = 1 }, .{ .u8 = compat.enumToInt(TypeId.bool) }, .{ .ref = values } });
    const children = try builder.references(([_]usize{ child, child })[0..child_count]);
    const field = try builder.table(&.{ .{ .ref = name }, .{ .u8 = 1 }, .{ .u8 = id }, .{ .ref = values }, .none, .{ .ref = children } });
    const fields = try builder.references(&.{field});
    const schema = try builder.table(&.{ .none, .{ .ref = fields } });
    return builder.finish(try builder.table(&.{ .{ .i16 = metadata_version }, .{ .u8 = compat.enumToInt(HeaderKind.schema) }, .{ .ref = schema }, .{ .i64 = 0 } }));
}

test "[failure] - [format]: a schema field with children that its type does not take is refused" {
    for ([_]struct { TypeId, usize, bool }{
        .{ .utf8, 0, true }, .{ .utf8, 1, false }, .{ .list, 0, false },
        .{ .list, 1, true }, .{ .list, 2, false }, .{ .struct_, 2, true },
    }) |case| {
        const id, const children, const valid = case;
        const bytes = try schemaWith(compat.enumToInt(id), children);
        defer gpa.free(bytes);
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        const fields = readSchema(arena.allocator(), (try readMessage(bytes)).header);
        if (valid) try std.testing.expectEqual(children, (try fields)[0].children.len) else try std.testing.expectError(error.InvalidSchema, fields);
    }
}

test "[failure] - [format]: a schema field of a type zparq does not read is refused by name" {
    const interval = 11;
    const fixed_size_list = 16;
    const duration = 18;
    const run_end_encoded = 22;
    const list_views = [_]u8{ 25, 26 };
    const unions = 14;
    for ([_]u8{ compat.enumToInt(TypeId.null), interval, unions, fixed_size_list, duration, run_end_encoded } ++ list_views) |id| {
        const bytes = try schemaWith(id, 0);
        defer gpa.free(bytes);
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        try std.testing.expectError(error.UnsupportedType, readSchema(arena.allocator(), (try readMessage(bytes)).header));
    }
}

test "[unit] - [flatbuffer]: a table with scalars, a string, and a vector reads back" {
    var builder: Builder = .{ .allocator = gpa };
    defer builder.deinit();
    const name = try builder.string("col");
    const first = try builder.table(&.{ .{ .i64 = 7 }, .{ .u8 = 3 } });
    const items = try builder.references(&.{first});
    const bytes = try builder.finish(try builder.table(&.{ .{ .ref = name }, .none, .{ .i16 = -2 }, .{ .ref = items } }));
    defer gpa.free(bytes);
    const table: Table = try .at(bytes, try readAt(u32, bytes, 0));
    try std.testing.expectEqualStrings("col", (try table.string(0)).?);
    try std.testing.expectEqual(@as(u8, 9), try table.scalar(u8, 1, 9));
    try std.testing.expectEqual(@as(i16, -2), try table.scalar(i16, 2, 0));
    const list = (try table.vector(3)).?;
    try std.testing.expectEqual(@as(usize, 1), list.count);
    const child = try list.table(0);
    try std.testing.expectEqual(@as(i64, 7), try child.scalar(i64, 0, 0));
    try std.testing.expectEqual(@as(u8, 3), try child.scalar(u8, 1, 0));
    try std.testing.expectEqual(@as(?Vector, null), try child.vector(5));
}

test "[failure] - [flatbuffer]: a reference past the buffer is refused" {
    var builder: Builder = .{ .allocator = gpa };
    defer builder.deinit();
    const name = try builder.string("x");
    const bytes = try builder.finish(try builder.table(&.{.{ .ref = name }}));
    defer gpa.free(bytes);
    for ([_]usize{ bytes.len, bytes.len + 1, 0, std.math.maxInt(u32) }) |target| {
        bytes[0..4].* = littleBytes(@as(u32, @intCast(target)));
        try std.testing.expectError(error.InvalidFlatbuffer, rootOf(bytes));
    }
}
