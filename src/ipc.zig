//! Arrow IPC streams and files: their writer and their reader, the messages and the flatbuffers
//! these are made of, and the compression of bodies.
//!
//! Arrow IPC: the stream and file formats that Arrow implementations exchange,
//! written from and read into the Arrow C Data descriptors that `arrow.zig`
//! defines.
//!
//! `StreamWriter` takes the same input as `RecordWriter`: a struct schema and
//! struct arrays of rows. Each array becomes one record batch, and the stream
//! ends with the end-of-stream marker. Buffers are written as they are in
//! memory, with the alignment and rebasing the format needs, and no compute.
//!
//! Reads an Arrow IPC stream into the Arrow C Data descriptors of `arrow.zig`:
//! the schema, then one struct array per record batch.
//!
//! Each message body is read into one owned allocation, and the descriptors of
//! a batch point into it. Dictionaries are kept once per id and referenced by
//! every batch that uses them, so their bodies are reference counted. Every
//! descriptor holds one reference to its batch's block: a child moved out of
//! its parent stays valid after the parent is released.
//!
//! Input is checked before it is trusted: message framing, metadata bounds,
//! buffer extents, offsets, null counts, view references, and dictionary
//! indices. A violation is a named error, and no partial array is returned.
//!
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
//!
//! Arrow IPC metadata: the tables of messages, schemas, record batches,
//! dictionary batches, and footers, and the mapping between C Data format
//! strings and IPC types.
//!
//! A `Field` tree is the schema both directions share: the writer builds it
//! from a C Data schema, and the reader builds it from the schema message.
//! The names and zones of a decoded tree are copied into the arena that
//! `decodeFields` is given; the metadata they were read from may be freed.
//!
//! Flatbuffers as the Arrow IPC metadata uses them, without generated code.
//!
//! The builder writes from the end of the result toward its start, so an object
//! is written after the objects it refers to, and every reference is a positive
//! distance. An object is named by its mark: the count of bytes written when its
//! first (lowest-address) byte was written. The reader checks every offset,
//! length, and vtable entry against the buffer before it follows it.
//!
//! Body compression of Arrow IPC record and dictionary batches.
//!
//! Each buffer is compressed alone and written behind an 8-byte little-endian
//! uncompressed length. A buffer that does not shrink is stored as it is behind
//! the length -1. A zero-length buffer has no prefix. The codecs are the system
//! libraries that page compression already links: LZ4 frames and Zstandard.

const std = @import("std");

const arrow = @import("arrow.zig");
const bits = @import("bits.zig");
const codec_mod = @import("codec.zig");
const compat = @import("compat.zig");
const memory = @import("memory.zig");

/// The body codecs an IPC stream may use.

// --- Reader ---

pub const ReaderOptions = struct {
    /// The metadata bytes of one message, checked before they are read.
    max_message_metadata_bytes: usize = 64 * 1024 * 1024,
    /// The body bytes of one message, checked before they are read.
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

/// The first allocation of a message's bytes; larger messages grow from it.
const read_chunk = 1024 * 1024;

/// Zero offsets for an empty variable-width array whose offsets buffer is absent.
const zero_offsets: [2]u64 = .{ 0, 0 };

/// A message body: one allocation, shared by the descriptors that point into it.
const Body = struct {
    allocator: std.mem.Allocator,
    refs: usize,
    bytes: []align(8) u8,

    /// Takes ownership of `bytes`, which must come from `allocator`.
    fn wrap(allocator: std.mem.Allocator, bytes: []align(8) u8) ReadError!*Body {
        errdefer allocator.free(bytes);
        const body = try allocator.create(Body);
        body.* = .{ .allocator = allocator, .refs = 1, .bytes = bytes };
        return body;
    }

    fn retain(body: *Body) *Body {
        body.refs += 1;
        return body;
    }

    fn release(body: *Body) void {
        body.refs -= 1;
        if (body.refs != 0) return;
        const allocator = body.allocator;
        allocator.free(body.bytes);
        allocator.destroy(body);
    }
};

/// The descriptors of one exported array or schema, and the bodies they point
/// into. `refs` counts the descriptors that have not been released.
const BatchMemory = struct {
    allocator: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    bodies: std.ArrayList(*Body) = .empty,
    built: usize = 0,
    refs: usize = 0,

    fn create(allocator: std.mem.Allocator) ReadError!*BatchMemory {
        const block = try allocator.create(BatchMemory);
        block.* = .{ .allocator = allocator, .arena = .init(allocator) };
        return block;
    }

    /// Frees a block whose descriptors were never handed out.
    fn discard(block: *BatchMemory) void {
        block.releaseBodies();
        block.arena.deinit();
        block.allocator.destroy(block);
    }

    fn releaseBodies(block: *BatchMemory) void {
        for (block.bodies.items) |body| body.release();
        block.bodies.deinit(block.allocator);
    }

    /// Releases one descriptor's reference, and frees the block with the last one.
    fn release(block: *BatchMemory) void {
        block.refs -= 1;
        if (block.refs != 0) return;
        block.releaseBodies();
        const allocator = block.allocator;
        block.arena.deinit();
        allocator.destroy(block);
    }
};

/// One message read from the stream: its metadata, its decoded header, and its body.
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

/// The nodes, buffers, and variadic counts of one batch, copied out of its metadata.
const LoadedBatch = struct {
    length: usize,
    nodes: []const FieldNode,
    /// The spans name the body the batch reads from; a compressed body is decoded first.
    buffers: []BufferSpan,
    variadic: []const i64,
};

/// A dictionary's entries: its batch and body, kept until a batch of the same id replaces it.
const LoadedDictionary = struct {
    id: i64,
    batch: LoadedBatch,
    body: *Body,
};

pub const StreamReader = struct {
    allocator: std.mem.Allocator,
    source: *std.Io.Reader,
    options: ReaderOptions,
    /// The schema's fields, with their names and zones copied in.
    arena: std.heap.ArenaAllocator,
    fields: []const Field,
    dictionaries: std.ArrayList(LoadedDictionary) = .empty,
    /// The messages still to read, when the input is an IPC file whose footer
    /// counts them. Null reads to the end-of-stream marker.
    messages_left: ?usize = null,
    state: enum { open, finished, failed } = .open,

    /// Reads the schema message. `source` is borrowed until `deinit`.
    pub fn init(allocator: std.mem.Allocator, source: *std.Io.Reader, options: ReaderOptions) ReadError!StreamReader {
        return open(allocator, source, options, null);
    }

    /// Reads the schema message of a source that holds exactly `messages` messages.
    fn open(allocator: std.mem.Allocator, source: *std.Io.Reader, options: ReaderOptions, messages: ?usize) ReadError!StreamReader {
        var self: StreamReader = .{ .allocator = allocator, .source = source, .options = options, .arena = .init(allocator), .fields = &.{}, .messages_left = messages };
        errdefer self.deinit();
        var frame = (try self.readFrame()) orelse return error.InvalidStream;
        defer frame.deinit();
        if (frame.message.kind != .schema) return error.InvalidStream;
        // The parsed fields are charged to the message limit: a field costs more
        // in memory than the few bytes it takes in the message.
        var budget: memory.Budget = .{ .used = 0, .limit = options.max_message_metadata_bytes };
        var charge: memory.BudgetAllocator = .{ .backing = self.arena.allocator(), .budget = &budget };
        self.fields = decodeFields(charge.allocator(), frame.message.header) catch |err| {
            return if (err == error.OutOfMemory and budget.denied) error.MetadataTooLarge else err;
        };
        return self;
    }

    pub fn deinit(self: *StreamReader) void {
        for (self.dictionaries.items) |dictionary| {
            dictionary.body.release();
            self.allocator.free(dictionary.batch.nodes);
            self.allocator.free(dictionary.batch.buffers);
            self.allocator.free(dictionary.batch.variadic);
        }
        self.dictionaries.deinit(self.allocator);
        self.arena.deinit();
        self.* = undefined;
    }

    /// The schema as C Data descriptors, owned by the caller.
    pub fn arrowSchema(self: *StreamReader) ReadError!arrow.Schema {
        if (self.state != .open) return error.InvalidState;
        const block = try BatchMemory.create(self.allocator);
        errdefer block.discard();
        const arena = block.arena.allocator();
        const children = try arena.alloc(*arrow.Schema, self.fields.len);
        for (self.fields, children) |*field, *slot| slot.* = try schemaOf(block, field, 1);
        block.built += 1;
        block.refs = block.built;
        return .{
            .format = "+s",
            .name = "",
            .n_children = @intCast(children.len),
            .children = if (children.len == 0) null else children.ptr,
            .release = releaseSchema,
            .private_data = block,
        };
    }

    /// The next record batch as a struct array, owned by the caller; null at the
    /// end of the stream. Dictionary messages are stored and not returned. A
    /// failed read leaves the reader failed, and later calls return `InvalidState`.
    pub fn nextArray(self: *StreamReader) ReadError!?arrow.Array {
        if (self.state == .finished) return null;
        if (self.state != .open) return error.InvalidState;
        errdefer self.state = .failed;
        while (true) {
            var frame = (try self.readFrame()) orelse {
                self.state = .finished;
                return null;
            };
            defer frame.deinit();
            switch (frame.message.kind) {
                .dictionary_batch => try self.storeDictionary(&frame),
                .record_batch => return try self.buildRecord(&frame),
                .schema, .none => return error.InvalidStream,
            }
        }
    }

    /// Reads one message, or null at the end-of-stream marker or at a clean end of
    /// input. A file's messages end at its footer: after the last counted message,
    /// the input holds at most an end-of-stream marker, which the file writer
    /// places before the footer, and nothing more.
    fn readFrame(self: *StreamReader) ReadError!?Frame {
        if (self.messages_left) |left| {
            if (left == 0) return self.finishFileMessages();
            self.messages_left = left - 1;
        }
        // A stream may end without its marker, at a message boundary; a file has
        // counted its messages, so an early end is a truncation.
        if (!try self.hasInput()) return if (self.messages_left == null) null else error.TruncatedStream;
        const marker = try self.takeU32();
        if (marker != continuation) return error.InvalidStream;
        const length = try self.takeU32();
        if (length == 0) return null;
        if (length > self.options.max_message_metadata_bytes) return error.MetadataTooLarge;
        if (length % 8 != 0) return error.InvalidStream;
        const metadata = try self.readBytes(length);
        errdefer self.allocator.free(metadata);
        const message = try readMessage(metadata);
        if (message.body_length > self.options.max_message_body_bytes) return error.BodyTooLarge;
        const body_length: usize = @intCast(message.body_length);
        if (body_length % 8 != 0) return error.InvalidStream;
        const body = try Body.wrap(self.allocator, try self.readBytes(body_length));
        return .{ .allocator = self.allocator, .metadata = metadata, .message = message, .body = body };
    }

    /// Reads `length` bytes into a new allocation. The allocation grows as the
    /// input arrives, so a damaged length reserves no more than the input has
    /// delivered (twice over, at most).
    fn readBytes(self: *StreamReader, length: usize) ReadError![]align(8) u8 {
        var bytes = try self.allocator.alignedAlloc(u8, .@"8", @min(length, read_chunk));
        errdefer self.allocator.free(bytes);
        var filled: usize = 0;
        while (filled < length) {
            if (filled == bytes.len) bytes = try self.allocator.realloc(bytes, @min(length, 2 * bytes.len));
            self.source.readSliceAll(bytes[filled..]) catch |err| return mapReadError(err);
            filled = bytes.len;
        }
        return bytes;
    }

    fn takeU32(self: *StreamReader) ReadError!u32 {
        return self.source.takeInt(u32, .little) catch |err| mapReadError(err);
    }

    /// The input after a file's counted messages: an optional end-of-stream
    /// marker, then the end of the input.
    fn finishFileMessages(self: *StreamReader) ReadError!?Frame {
        if (!try self.hasInput()) return null;
        if (try self.takeU32() != continuation) return error.InvalidStream;
        if (try self.takeU32() != 0) return error.InvalidStream;
        if (try self.hasInput()) return error.InvalidStream;
        return null;
    }

    /// Whether the input has another byte. A read failure is an error; the end is not.
    fn hasInput(self: *StreamReader) ReadError!bool {
        _ = self.source.peekByte() catch |err| switch (err) {
            error.EndOfStream => return false,
            error.ReadFailed => return error.ReadFailed,
        };
        return true;
    }

    /// The body a batch reads from: the frame's own body, or a new body with every
    /// buffer decoded when the batch is compressed. The spans are rewritten to
    /// the decoded body. The caller owns one reference.
    fn batchBody(self: *StreamReader, frame: *Frame, view: BatchView, batch: LoadedBatch) ReadError!*Body {
        const codec = view.codec orelse return frame.body.retain();
        const bytes = try decodeBody(self.allocator, codec, frame.body.bytes, batch.buffers, self.options.max_message_body_bytes);
        return Body.wrap(self.allocator, bytes);
    }

    fn storeDictionary(self: *StreamReader, frame: *Frame) ReadError!void {
        const view = try DictionaryView.decode(frame.message.header);
        if (view.is_delta) return error.UnsupportedType;
        const batch = try copyBatch(self.allocator, view.batch);
        errdefer freeBatch(self.allocator, batch);
        const body = try self.batchBody(frame, view.batch, batch);
        errdefer body.release();
        for (self.dictionaries.items) |*entry| {
            if (entry.id != view.id) continue;
            freeBatch(self.allocator, entry.batch);
            entry.body.release();
            entry.* = .{ .id = view.id, .batch = batch, .body = body };
            return;
        }
        try self.dictionaries.append(self.allocator, .{ .id = view.id, .batch = batch, .body = body });
    }

    fn buildRecord(self: *StreamReader, frame: *Frame) ReadError!arrow.Array {
        const view = try BatchView.decode(frame.message.header);
        const length = std.math.cast(usize, view.length) orelse return error.Overflow;
        const batch = try copyBatch(self.allocator, view);
        defer freeBatch(self.allocator, batch);
        const block = try BatchMemory.create(self.allocator);
        errdefer block.discard();
        const body = try self.batchBody(frame, view, batch);
        block.bodies.append(self.allocator, body) catch |err| {
            body.release();
            return err;
        };
        var ctx: Context = .{
            .arena = block.arena.allocator(),
            .block = block,
            .body = body.bytes,
            .batch = batch,
            .dictionaries = self.dictionaries.items,
        };
        const children = try ctx.arena.alloc(*arrow.Array, self.fields.len);
        for (self.fields, children) |*field, *slot| slot.* = try ctx.describe(field, length, 0);
        try ctx.finish();
        const root = try ctx.arena.create(arrow.Array);
        block.built += 1;
        root.* = .{
            .length = @intCast(length),
            .null_count = 0,
            .n_buffers = 1,
            .buffers = &root_buffer,
            .n_children = @intCast(children.len),
            .children = if (children.len == 0) null else children.ptr,
            .release = releaseArray,
            .private_data = block,
        };
        block.refs = block.built;
        return root.*;
    }
};

/// A null validity pointer for the root struct of a batch, which has no nulls.
const root_buffer: [1]?*const anyopaque = .{null};

/// The state of one batch's descriptor tree: the cursors through its nodes and
/// buffers, and the body the buffers point into.
const Context = struct {
    arena: std.mem.Allocator,
    block: *BatchMemory,
    body: []const u8,
    batch: LoadedBatch,
    next_node: usize = 0,
    next_buffer: usize = 0,
    next_variadic: usize = 0,
    /// The dictionaries a dictionary field may refer to.
    dictionaries: []const LoadedDictionary,

    fn describe(ctx: *Context, field: *const Field, expected: ?usize, depth: usize) ReadError!*arrow.Array {
        if (depth > max_depth) return error.UnsupportedType;
        const node = try ctx.takeNode();
        const length = std.math.cast(usize, node.length) orelse return error.InvalidArray;
        if (expected) |want| if (length != want) return error.InvalidArray;
        const nulls = std.math.cast(usize, node.null_count) orelse return error.InvalidArray;
        if (nulls > length) return error.InvalidArray;
        if (field.dictionary) |dictionary| return ctx.describeDictionary(field, dictionary, length, nulls);
        var buffers: [3]?*const anyopaque = @splat(null);
        var count: usize = 0;
        var children: []*arrow.Array = &.{};
        var extra_buffers: []?*const anyopaque = &.{};
        switch (field.type) {
            .bool => {
                buffers[0] = try ctx.validity(length, nulls);
                buffers[1] = try ctx.bitmap(length);
                count = 2;
            },
            .int, .float, .decimal, .date, .time, .timestamp, .fixed_binary => {
                buffers[0] = try ctx.validity(length, nulls);
                buffers[1] = try ctx.fixed(length, try fixedWidth(field.type));
                count = 2;
            },
            .binary, .utf8, .large_binary, .large_utf8 => {
                const wide = field.type == .large_binary or field.type == .large_utf8;
                buffers[0] = try ctx.validity(length, nulls);
                const span = try ctx.offsets(length, wide);
                const data = try ctx.takeBytes();
                if (span.end > data.len) return error.InvalidArray;
                buffers[1] = span.pointer;
                buffers[2] = @ptrCast(data.ptr);
                count = 3;
            },
            .binary_view, .utf8_view => {
                buffers[0] = try ctx.validity(length, nulls);
                const view_ptr = try ctx.views(length);
                const variadic = try ctx.takeVariadic();
                const data_buffers = try ctx.arena.alloc(?*const anyopaque, variadic + 3);
                const sizes = try ctx.arena.alloc(i64, variadic);
                data_buffers[0] = buffers[0];
                data_buffers[1] = view_ptr;
                for (0..variadic) |i| {
                    const data = try ctx.takeBytes();
                    data_buffers[2 + i] = @ptrCast(data.ptr);
                    sizes[i] = @intCast(data.len);
                }
                const view_bytes: [*]const u8 = @ptrCast(view_ptr);
                try checkReadViews(view_bytes[0 .. length * arrow.view_bytes], sizes);
                data_buffers[2 + variadic] = @ptrCast(sizes.ptr);
                extra_buffers = data_buffers;
                count = variadic + 3;
            },
            .list, .large_list, .map => {
                buffers[0] = try ctx.validity(length, nulls);
                const span = try ctx.offsets(length, field.type == .large_list);
                buffers[1] = span.pointer;
                count = 2;
                if (field.children.len != 1) return error.InvalidSchema;
                const child = try ctx.arena.alloc(*arrow.Array, 1);
                child[0] = try ctx.describe(&field.children[0], null, depth + 1);
                if (@as(i64, @intCast(span.end)) > child[0].length) return error.InvalidArray;
                children = child;
            },
            .struct_ => {
                buffers[0] = try ctx.validity(length, nulls);
                count = 1;
                children = try ctx.arena.alloc(*arrow.Array, field.children.len);
                for (field.children, children) |*child_field, *slot| {
                    slot.* = try ctx.describe(child_field, length, depth + 1);
                }
            },
        }
        if (extra_buffers.len != 0) {
            return ctx.newArray(extra_buffers, children, length, nulls);
        }
        return ctx.newArray(buffers[0..count], children, length, nulls);
    }

    /// A dictionary field: its indices in this batch, checked against the
    /// dictionary, and its entries as the dictionary's own descriptor.
    fn describeDictionary(ctx: *Context, field: *const Field, dictionary: Dictionary, length: usize, nulls: usize) ReadError!*arrow.Array {
        const entry = findDictionary(ctx.dictionaries, dictionary.id) orelse return error.InvalidStream;
        const width = try fixedWidth(dictionary.index);
        const signed = dictionary.index.int.signed;
        const valid_ptr = try ctx.validity(length, nulls);
        const indices = try ctx.fixed(length, width);
        const values: i64 = @intCast(entry.batch.length);
        if (indices) |raw_indices| {
            const raw: [*]const u8 = @ptrCast(raw_indices);
            for (0..length) |i| {
                if (valid_ptr) |raw_validity| {
                    const valid = @as([*]const u8, @ptrCast(raw_validity));
                    if (!bits.get(valid[0 .. (length + 7) / 8], i)) continue;
                }
                const index = readIndex(raw[i * width ..][0..width], signed);
                if (index < 0 or index >= values) return error.InvalidArray;
            }
        }
        var value_field = field.*;
        value_field.dictionary = null;
        var dictionary_context: Context = .{
            .arena = ctx.arena,
            .block = ctx.block,
            .body = entry.body.bytes,
            .batch = entry.batch,
            .dictionaries = ctx.dictionaries,
        };
        const dictionary_array = try dictionary_context.describe(&value_field, entry.batch.length, 0);
        try dictionary_context.finish();
        const body = entry.body.retain();
        ctx.block.bodies.append(ctx.block.allocator, body) catch |err| {
            body.release();
            return err;
        };
        const buffers = [2]?*const anyopaque{ valid_ptr, indices };
        const array = try ctx.newArray(&buffers, try ctx.arena.alloc(*arrow.Array, 0), length, nulls);
        array.dictionary = dictionary_array;
        return array;
    }

    fn takeNode(ctx: *Context) ReadError!FieldNode {
        if (ctx.next_node >= ctx.batch.nodes.len) return error.InvalidStream;
        ctx.next_node += 1;
        const node = ctx.batch.nodes[ctx.next_node - 1];
        if (node.length < 0 or node.null_count < 0) return error.InvalidArray;
        return node;
    }

    /// The next buffer's bytes, which lie inside the body.
    fn takeBytes(ctx: *Context) ReadError![]const u8 {
        if (ctx.next_buffer >= ctx.batch.buffers.len) return error.InvalidStream;
        const span = ctx.batch.buffers[ctx.next_buffer];
        ctx.next_buffer += 1;
        if (span.offset < 0 or span.length < 0) return error.InvalidStream;
        const offset: usize = @intCast(span.offset);
        const length: usize = @intCast(span.length);
        const end = std.math.add(usize, offset, length) catch return error.InvalidStream;
        if (end > ctx.body.len) return error.InvalidStream;
        return ctx.body[offset..end];
    }

    /// The data buffer count of the next view field. Each data buffer takes one
    /// buffer entry, so a count past the remaining entries is refused before any
    /// allocation.
    fn takeVariadic(ctx: *Context) ReadError!usize {
        if (ctx.next_variadic >= ctx.batch.variadic.len) return error.InvalidStream;
        ctx.next_variadic += 1;
        const count = ctx.batch.variadic[ctx.next_variadic - 1];
        if (count < 0) return error.InvalidStream;
        const remaining = ctx.batch.buffers.len - ctx.next_buffer;
        if (count > remaining) return error.InvalidStream;
        return @intCast(count);
    }

    /// The validity bitmap, or null when the values have no nulls. A bitmap must
    /// hold exactly `nulls` nulls among the `length` values.
    fn validity(ctx: *Context, length: usize, nulls: usize) ReadError!?*const anyopaque {
        const bytes = try ctx.takeBytes();
        if (bytes.len == 0) {
            if (nulls != 0) return error.InvalidArray;
            return null;
        }
        if (bytes.len < (length + 7) / 8) return error.InvalidArray;
        if (length - bits.count(bytes, 0, length) != nulls) return error.InvalidArray;
        return bytes.ptr;
    }

    fn bitmap(ctx: *Context, length: usize) ReadError!?*const anyopaque {
        const bytes = try ctx.takeBytes();
        if (bytes.len < (length + 7) / 8) return error.InvalidArray;
        if (length == 0) return null;
        return bytes.ptr;
    }

    fn fixed(ctx: *Context, length: usize, width: usize) ReadError!?*const anyopaque {
        const bytes = try ctx.takeBytes();
        const need = std.math.mul(usize, length, width) catch return error.Overflow;
        if (bytes.len < need) return error.InvalidArray;
        if (length == 0) return null;
        return bytes.ptr;
    }

    /// The offsets of `length` values, which must start at a non-negative value,
    /// never decrease, and end at `end`. An absent buffer is valid only for no values.
    fn offsets(ctx: *Context, length: usize, wide: bool) ReadError!Offsets {
        const width: usize = if (wide) 8 else 4;
        const bytes = try ctx.takeBytes();
        const entries = length + 1;
        const need = std.math.mul(usize, entries, width) catch return error.Overflow;
        if (bytes.len < need) return error.InvalidArray;
        const first = readOffset(bytes, 0, wide);
        if (first < 0) return error.InvalidArray;
        var previous = first;
        for (1..entries) |i| {
            const value = readOffset(bytes, i, wide);
            if (value < previous) return error.InvalidArray;
            previous = value;
        }
        return .{ .pointer = bytes.ptr, .end = @intCast(previous) };
    }

    /// The views of `length` values. The views themselves are checked later, once
    /// the data buffers are known.
    fn views(ctx: *Context, length: usize) ReadError!*const anyopaque {
        const bytes = try ctx.takeBytes();
        const need = std.math.mul(usize, length, arrow.view_bytes) catch return error.Overflow;
        if (bytes.len < need) return error.InvalidArray;
        if (length == 0) return &zero_offsets;
        return bytes.ptr;
    }

    fn finish(ctx: *Context) ReadError!void {
        if (ctx.next_node != ctx.batch.nodes.len or ctx.next_buffer != ctx.batch.buffers.len or ctx.next_variadic != ctx.batch.variadic.len) return error.InvalidStream;
    }

    /// Creates the descriptor of one array. Its children and dictionary are
    /// descriptors of the same block, and each counts one reference.
    fn newArray(ctx: *Context, buffers_in: []const ?*const anyopaque, children: []*arrow.Array, length: usize, nulls: usize) ReadError!*arrow.Array {
        const array = try ctx.arena.create(arrow.Array);
        ctx.block.built += 1;
        const buffers = try ctx.arena.dupe(?*const anyopaque, buffers_in);
        array.* = .{
            .length = @intCast(length),
            .null_count = @intCast(nulls),
            .n_buffers = @intCast(buffers.len),
            .buffers = buffers.ptr,
            .n_children = @intCast(children.len),
            .children = if (children.len == 0) null else children.ptr,
            .release = releaseArray,
            .private_data = ctx.block,
        };
        return array;
    }
};

/// The offsets buffer of a variable-width array: its pointer, and the end of its values.
const Offsets = struct { pointer: ?*const anyopaque, end: usize };

fn findDictionary(dictionaries: []const LoadedDictionary, id: i64) ?LoadedDictionary {
    for (dictionaries) |entry| if (entry.id == id) return entry;
    return null;
}

fn readOffset(bytes: []const u8, index: usize, wide: bool) i64 {
    if (wide) return std.mem.readInt(i64, bytes[index * 8 ..][0..8], .little);
    return std.mem.readInt(i32, bytes[index * 4 ..][0..4], .little);
}

fn readIndex(bytes: []const u8, signed: bool) i64 {
    return switch (bytes.len) {
        1 => if (signed) @as(i64, std.mem.readInt(i8, bytes[0..1], .little)) else @as(i64, bytes[0]),
        2 => if (signed) @as(i64, std.mem.readInt(i16, bytes[0..2], .little)) else @as(i64, std.mem.readInt(u16, bytes[0..2], .little)),
        4 => if (signed) @as(i64, std.mem.readInt(i32, bytes[0..4], .little)) else @as(i64, std.mem.readInt(u32, bytes[0..4], .little)),
        else => if (signed) std.mem.readInt(i64, bytes[0..8], .little) else std.math.cast(i64, std.mem.readInt(u64, bytes[0..8], .little)) orelse -1,
    };
}

/// Checks each view: an inline view holds its bytes; any other names a data
/// buffer and a range inside it.
fn checkReadViews(views: []const u8, sizes: []const i64) ReadError!void {
    var i: usize = 0;
    while (i < views.len) : (i += arrow.view_bytes) {
        const view = views[i..][0..arrow.view_bytes];
        const length = std.mem.readInt(i32, view[0..4], .little);
        if (length < 0) return error.InvalidArray;
        if (length <= arrow.view_inline_max) continue;
        const buffer = std.mem.readInt(i32, view[8..12], .little);
        const offset = std.mem.readInt(i32, view[12..16], .little);
        if (buffer < 0 or @as(usize, @intCast(buffer)) >= sizes.len) return error.InvalidArray;
        if (offset < 0) return error.InvalidArray;
        const end = std.math.add(i64, offset, length) catch return error.InvalidArray;
        if (end > sizes[@intCast(buffer)]) return error.InvalidArray;
    }
}

fn copyBatch(allocator: std.mem.Allocator, view: BatchView) ReadError!LoadedBatch {
    const length = std.math.cast(usize, view.length) orelse return error.Overflow;
    try view.nodes.requireExtent(16);
    try view.buffers.requireExtent(16);
    if (view.variadic) |vector| try vector.requireExtent(8);
    const nodes = try allocator.alloc(FieldNode, view.nodes.count);
    errdefer allocator.free(nodes);
    for (nodes, 0..) |*node, i| node.* = try view.node(i);
    const buffers = try allocator.alloc(BufferSpan, view.buffers.count);
    errdefer allocator.free(buffers);
    for (buffers, 0..) |*span, i| span.* = try view.buffer(i);
    const variadic_count: usize = if (view.variadic) |vector| vector.count else 0;
    const variadic = try allocator.alloc(i64, variadic_count);
    errdefer allocator.free(variadic);
    for (variadic, 0..) |*count, i| count.* = try view.variadicCount(i);
    return .{ .length = length, .nodes = nodes, .buffers = buffers, .variadic = variadic };
}

fn freeBatch(allocator: std.mem.Allocator, batch: LoadedBatch) void {
    allocator.free(batch.nodes);
    allocator.free(batch.buffers);
    allocator.free(batch.variadic);
}

fn mapReadError(err: anytype) ReadError {
    return switch (err) {
        error.EndOfStream => error.TruncatedStream,
        error.ReadFailed => error.ReadFailed,
    };
}

// --- C Stream export ---

const StreamOwner = struct {
    allocator: std.mem.Allocator,
    reader: StreamReader,
    /// The source a file reader owns, released with the stream.
    source: ?*std.Io.Reader = null,
    last_error: ?[*:0]const u8 = null,
};

/// Reads an Arrow IPC file held in memory. The footer is checked first; its
/// blocks count the messages between the magic and the footer, which are then
/// read in order, as a stream.
pub const FileReader = struct {
    allocator: std.mem.Allocator,
    /// Heap-allocated, so the stream's pointer to it stays valid when this value moves.
    source: *std.Io.Reader,
    stream: StreamReader,

    /// Opens the file in `bytes`, which must outlive the reader.
    pub fn openBuffer(allocator: std.mem.Allocator, bytes: []const u8, options: ReaderOptions) ReadError!FileReader {
        const region = try fileRegion(bytes);
        const source = try allocator.create(std.Io.Reader);
        errdefer allocator.destroy(source);
        source.* = std.Io.Reader.fixed(region.body);
        const stream = try StreamReader.open(allocator, source, options, region.messages);
        return .{ .allocator = allocator, .source = source, .stream = stream };
    }

    pub fn deinit(self: *FileReader) void {
        self.stream.deinit();
        self.allocator.destroy(self.source);
        self.* = undefined;
    }

    /// The schema as C Data descriptors, owned by the caller.
    pub fn arrowSchema(self: *FileReader) ReadError!arrow.Schema {
        return self.stream.arrowSchema();
    }

    /// The next record batch as a struct array, owned by the caller; null after the last.
    pub fn nextArray(self: *FileReader) ReadError!?arrow.Array {
        return self.stream.nextArray();
    }
};

const Region = struct { body: []const u8, messages: usize };

/// The messages of a file, between its leading magic and its footer, and how many
/// there are. The magic is checked at both ends, and the footer must fit between them.
fn fileRegion(bytes: []const u8) ReadError!Region {
    const magic = "ARROW1";
    const trailer = 10;
    if (bytes.len < 8 + trailer) return error.InvalidStream;
    if (!std.mem.eql(u8, bytes[0..magic.len], magic)) return error.InvalidStream;
    if (!std.mem.eql(u8, bytes[bytes.len - magic.len ..], magic)) return error.InvalidStream;
    const footer_length: usize = std.mem.readInt(u32, bytes[bytes.len - trailer ..][0..4], .little);
    if (footer_length > bytes.len - 8 - trailer) return error.InvalidStream;
    const footer_start = bytes.len - trailer - footer_length;
    const footer = try FooterView.decode(bytes[footer_start .. bytes.len - trailer]);
    const dictionaries = footer.dictionaries.count;
    const records = footer.records.count;
    return .{ .body = bytes[8..footer_start], .messages = 1 + dictionaries + records };
}

/// Exports the batches of `reader` as an Arrow C stream of owned struct arrays,
/// the same shape `arrow.exportRecordStream` gives. The stream takes `reader`; on
/// error the caller keeps it. Each array releases independently of the stream and
/// stays valid after both are destroyed. The end of the stream is an array with a
/// null `release`.
pub fn exportStream(reader: StreamReader) error{OutOfMemory}!arrow.Stream {
    return exportOwned(reader, null);
}

/// The same stream for a file: the stream takes `file`, including its source.
pub fn exportFileStream(file: FileReader) error{OutOfMemory}!arrow.Stream {
    return exportOwned(file.stream, file.source);
}

fn exportOwned(reader: StreamReader, source: ?*std.Io.Reader) error{OutOfMemory}!arrow.Stream {
    const owner = try reader.allocator.create(StreamOwner);
    owner.* = .{ .allocator = reader.allocator, .reader = reader, .source = source };
    return .{ .get_schema = streamSchema, .get_next = streamNext, .get_last_error = streamLastError, .release = releaseStream, .private_data = owner };
}

fn streamOwner(stream: *arrow.Stream) *StreamOwner {
    return @ptrCast(@alignCast(stream.private_data.?));
}

const streamStatus = arrow.streamStatus;

fn streamSchema(stream: *arrow.Stream, schema: *arrow.Schema) callconv(.c) c_int {
    schema.* = .{};
    const owner = streamOwner(stream);
    schema.* = owner.reader.arrowSchema() catch |err| {
        owner.last_error = @errorName(err).ptr;
        return streamStatus(err);
    };
    owner.last_error = null;
    return 0;
}

fn streamNext(stream: *arrow.Stream, array: *arrow.Array) callconv(.c) c_int {
    array.* = .{};
    const owner = streamOwner(stream);
    const next = owner.reader.nextArray() catch |err| {
        owner.last_error = @errorName(err).ptr;
        return streamStatus(err);
    } orelse {
        owner.last_error = null;
        return 0;
    };
    array.* = next;
    owner.last_error = null;
    return 0;
}

fn streamLastError(stream: *arrow.Stream) callconv(.c) ?[*:0]const u8 {
    return streamOwner(stream).last_error;
}

fn releaseStream(stream: *arrow.Stream) callconv(.c) void {
    const owner = streamOwner(stream);
    const allocator = owner.allocator;
    owner.reader.deinit();
    if (owner.source) |source| allocator.destroy(source);
    allocator.destroy(owner);
    stream.release = null;
    stream.private_data = null;
}

// --- Descriptor release ---

fn releaseArray(array: *arrow.Array) callconv(.c) void {
    const block: *BatchMemory = @ptrCast(@alignCast(array.private_data.?));
    arrow.releaseChildren(array);
    array.release = null;
    array.private_data = null;
    block.release();
}

fn releaseSchema(schema: *arrow.Schema) callconv(.c) void {
    const block: *BatchMemory = @ptrCast(@alignCast(schema.private_data.?));
    arrow.releaseChildren(schema);
    schema.release = null;
    schema.private_data = null;
    block.release();
}

// --- Schema descriptors ---

/// The C Data schema of a field, in `block`. A dictionary field's format is its
/// index type, and its value type is the dictionary schema.
fn schemaOf(block: *BatchMemory, field: *const Field, depth: usize) ReadError!*arrow.Schema {
    if (depth > max_depth) return error.UnsupportedType;
    const arena = block.arena.allocator();
    const node = try arena.create(arrow.Schema);
    block.built += 1;
    var flags: i64 = if (field.nullable) 2 else 0;
    const name = try arena.dupeSentinel(u8, field.name, 0);
    if (field.dictionary) |dictionary| {
        if (dictionary.ordered) flags |= 1;
        const value = try arena.create(arrow.Schema);
        block.built += 1;
        const value_children = try schemasOf(block, field.children, depth);
        value.* = .{
            .format = (try formatOf(arena, field.type)).ptr,
            .name = "",
            .n_children = @intCast(value_children.len),
            .children = if (value_children.len == 0) null else value_children.ptr,
            .release = releaseSchema,
            .private_data = block,
        };
        node.* = .{
            .format = (try formatOf(arena, dictionary.index)).ptr,
            .name = name.ptr,
            .flags = flags,
            .dictionary = value,
            .release = releaseSchema,
            .private_data = block,
        };
        return node;
    }
    if (field.type == .map and field.type.map.keys_sorted) flags |= 4;
    const children = try schemasOf(block, field.children, depth);
    node.* = .{
        .format = (try formatOf(arena, field.type)).ptr,
        .name = name.ptr,
        .flags = flags,
        .n_children = @intCast(children.len),
        .children = if (children.len == 0) null else children.ptr,
        .release = releaseSchema,
        .private_data = block,
    };
    return node;
}

fn schemasOf(block: *BatchMemory, fields: []const Field, depth: usize) ReadError![]*arrow.Schema {
    const children = try block.arena.allocator().alloc(*arrow.Schema, fields.len);
    for (fields, children) |*field, *slot| slot.* = try schemaOf(block, field, depth + 1);
    return children;
}

// --- Writer ---

pub const WriteError = error{ OutOfMemory, WriteFailed, InvalidState, InvalidArray, InvalidSchema, UnsupportedType, StreamFailed, Overflow, CompressionFailed, DictionaryReplacement };

/// The same nesting limit as the reader.
pub const WriterOptions = struct {
    /// The codec of every buffer of every batch, or null for none.
    compression: ?BodyCodec = null,
};

/// The magic that opens and closes an IPC file, padded to eight bytes at its start.
const file_magic = "ARROW1";

const Kind = enum { stream, file };

pub const StreamWriter = struct {
    allocator: std.mem.Allocator,
    sink: *std.Io.Writer,
    /// Owns the field tree, which copies every name and zone of the schema.
    arena: std.heap.ArenaAllocator,
    fields: []const Field,
    compression: ?BodyCodec,
    kind: Kind,
    /// Bytes written so far, which name the blocks of a file.
    position: u64 = 0,
    dictionary_blocks: std.ArrayList(Block) = .empty,
    record_blocks: std.ArrayList(Block) = .empty,
    /// A file holds one dictionary per id, so it keeps the uncompressed body of
    /// each id's dictionary to compare later batches' dictionaries with.
    written: std.ArrayList(WrittenDictionary) = .empty,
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
        const metadata = try schemaMessage(allocator, fields);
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
        const footer = try footerBytes(self.allocator, self.fields, self.dictionary_blocks.items, self.record_blocks.items);
        defer self.allocator.free(footer);
        try self.sink.writeAll(footer);
        try self.sink.writeInt(u32, std.math.cast(u32, footer.len) orelse return error.Overflow, .little);
        try self.sink.writeAll(file_magic);
    }

    fn writeRecord(self: *StreamWriter, layout: *Layout, length: usize) WriteError!void {
        try self.encode(layout);
        const spans = try bodySpans(self.allocator, layout.pieces.items);
        defer self.allocator.free(spans.buffers);
        const metadata = try recordBatchMessage(self.allocator, .{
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
        const metadata = try dictionaryBatchMessage(self.allocator, pending.id, .{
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
    fn block(offset: u64, metadata_length: usize, body_length: i64) WriteError!Block {
        return .{
            .offset = std.math.cast(i64, offset) orelse return error.Overflow,
            .metadata_length = std.math.cast(i32, 8 + metadata_length) orelse return error.Overflow,
            .body_length = body_length,
        };
    }

    /// Replaces the body pieces with their compressed form, when the writer compresses.
    fn encode(self: *StreamWriter, layout: *Layout) WriteError!void {
        const codec = self.compression orelse return;
        try encodePieces(layout.allocator, codec, layout.pieces.items, &layout.owned);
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
const WrittenDictionary = struct { id: i64, body: []u8 };

/// A dictionary to write before the record batch that uses it.
const Pending = struct {
    id: i64,
    field: Field,
    array: *const arrow.Array,
};

/// The nodes, body pieces, and variadic counts of one message, with the owned
/// scratch its pieces may point into.
const Layout = struct {
    allocator: std.mem.Allocator,
    nodes: std.ArrayList(FieldNode) = .empty,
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
    /// queues its entries. An array that holds fewer values is refused.
    fn add(self: *Layout, field: *const Field, array: *const arrow.Array, start: usize, length: usize) WriteError!void {
        const held = try addOffset(try nonNegative(array.length), array.offset);
        if (try checkedAdd(start, length) > held) return error.InvalidArray;
        const nulls = try nullCount(array, start, length);
        try self.nodes.append(self.allocator, .{ .length = @intCast(length), .null_count = @intCast(nulls) });
        if (field.dictionary) |dictionary| {
            try self.validity(array, start, length, nulls);
            try self.fixed(array, start, length, try fixedWidth(dictionary.index));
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
                try self.fixed(array, start, length, try fixedWidth(field.type));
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
        bits.fillBytes(out, 0);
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
        try checkWrittenViews(view_array, count, sizes);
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

    fn list(self: *Layout, array: *const arrow.Array, field: *const Field, start: usize, length: usize, nulls: usize, wide: bool) WriteError!void {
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

const BodySpans = struct { buffers: []BufferSpan, body_length: i64 };

/// The offset and length of each body piece, each piece padded to eight bytes.
fn bodySpans(allocator: std.mem.Allocator, pieces: []const []const u8) WriteError!BodySpans {
    const buffers = try allocator.alloc(BufferSpan, pieces.len);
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
fn checkWrittenViews(views: []const u8, count: usize, sizes: ?[*]const u8) WriteError!void {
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
fn topLevelFields(arena: std.mem.Allocator, schema: *const arrow.Schema, next_id: *i64) WriteError![]Field {
    const text = std.mem.span(schema.format orelse return error.InvalidSchema);
    if (!std.mem.eql(u8, text, "+s") or schema.dictionary != null) return error.InvalidSchema;
    return childFields(arena, schema, next_id, 0);
}

fn childFields(arena: std.mem.Allocator, schema: *const arrow.Schema, next_id: *i64, depth: usize) WriteError![]Field {
    if (depth > max_depth) return error.UnsupportedType;
    if (schema.n_children < 0) return error.InvalidSchema;
    const count: usize = @intCast(schema.n_children);
    const fields = try arena.alloc(Field, count);
    for (fields, 0..) |*field, i| {
        const child = try childSchema(schema, i);
        field.* = try fieldOf(arena, child, next_id, depth + 1);
    }
    return fields;
}

fn fieldOf(arena: std.mem.Allocator, schema: *const arrow.Schema, next_id: *i64, depth: usize) WriteError!Field {
    const text = std.mem.span(schema.format orelse return error.InvalidSchema);
    const name = if (schema.name) |name_text| try arena.dupe(u8, std.mem.span(name_text)) else "";
    const nullable = schema.flags & 2 != 0;
    if (schema.dictionary) |values| {
        if (values.dictionary != null) return error.UnsupportedType;
        const index = try fromFormat(text);
        if (index != .int) return error.InvalidSchema;
        const value_text = std.mem.span(values.format orelse return error.InvalidSchema);
        const value_type = try ownType(arena, try fromFormat(value_text));
        const id = next_id.*;
        next_id.* += 1;
        const children = try childFields(arena, values, next_id, depth);
        if (!value_type.takesChildren(children.len)) return error.InvalidSchema;
        return .{
            .name = name,
            .nullable = nullable,
            .type = value_type,
            .dictionary = .{ .id = id, .index = index, .ordered = schema.flags & 1 != 0 },
            .children = children,
        };
    }
    var t = try ownType(arena, try fromFormat(text));
    if (t == .map) t.map.keys_sorted = schema.flags & 4 != 0;
    const children = try childFields(arena, schema, next_id, depth);
    if (!t.takesChildren(children.len)) return error.InvalidSchema;
    return .{ .name = name, .nullable = nullable, .type = t, .children = children };
}

fn ownType(arena: std.mem.Allocator, t: Type) WriteError!Type {
    return switch (t) {
        .timestamp => |timestamp| .{ .timestamp = .{ .unit = timestamp.unit, .zone = try arena.dupe(u8, timestamp.zone) } },
        else => t,
    };
}

/// Whether two field trees have the same types, dictionaries, and nesting. Names
/// and nullability may differ.
fn sameFormats(a: []const Field, b: []const Field) bool {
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
fn sameType(a: Type, b: Type) bool {
    if (std.meta.activeTag(a) != std.meta.activeTag(b)) return false;
    return switch (a) {
        .timestamp => |left| left.unit == b.timestamp.unit and std.mem.eql(u8, left.zone, b.timestamp.zone),
        else => std.meta.eql(a, b),
    };
}

// --- Messages ---

/// The metadata version this writer emits: MetadataVersion V5.
const metadata_version = 4;
/// The oldest version the reader accepts: MetadataVersion V4.
const oldest_metadata_version = 3;

const TimeUnit = enum(u16) { second = 0, millisecond = 1, microsecond = 2, nanosecond = 3 };
const DateUnit = enum(u16) { day = 0, millisecond = 1 };
const Precision = enum(u16) { half = 0, single = 1, double = 2 };

/// The IPC `Type` union, by its numbers in Schema.fbs.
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

const Type = union(enum) {
    bool,
    int: struct { bits: u8, signed: bool },
    float: Precision,
    decimal: struct { precision: i32, scale: i32, bits: i32 },
    date: DateUnit,
    time: struct { unit: TimeUnit, bits: i32 },
    timestamp: struct { unit: TimeUnit, zone: []const u8 },
    fixed_binary: i32,
    binary,
    large_binary,
    utf8,
    large_utf8,
    binary_view,
    utf8_view,
    list,
    large_list,
    struct_,
    map: struct { keys_sorted: bool },

    /// Whether a field of this type may have `count` child fields.
    pub fn takesChildren(t: Type, count: usize) bool {
        return switch (t) {
            .list, .large_list, .map => count == 1,
            .struct_ => true,
            else => count == 0,
        };
    }
};

/// The integer type of a dictionary's indices, the value type of its entries,
/// and whether the entries are ordered.
const Dictionary = struct {
    id: i64,
    index: Type,
    ordered: bool,
};

const Field = struct {
    name: []const u8 = "",
    nullable: bool = false,
    type: Type,
    dictionary: ?Dictionary = null,
    children: []const Field = &.{},
};

const FormatError = error{ UnsupportedType, InvalidSchema };
const DecodeError = ParseError || FormatError || error{OutOfMemory};

/// The C Data format string of a type, which is the type's name in the schema.
/// Dictionary fields use the index type's format, and their value type is the
/// dictionary schema.
fn formatOf(allocator: std.mem.Allocator, t: Type) error{OutOfMemory}![:0]u8 {
    return switch (t) {
        .bool => allocator.dupeSentinel(u8, "b", 0),
        .int => |int| allocator.dupeSentinel(u8, switch (int.bits) {
            8 => if (int.signed) "c" else "C",
            16 => if (int.signed) "s" else "S",
            32 => if (int.signed) "i" else "I",
            else => if (int.signed) "l" else "L",
        }, 0),
        .float => |precision| allocator.dupeSentinel(u8, switch (precision) {
            .half => "e",
            .single => "f",
            .double => "g",
        }, 0),
        .decimal => |decimal| if (decimal.bits == 256)
            std.fmt.allocPrintSentinel(allocator, "d:{d},{d},256", .{ decimal.precision, decimal.scale }, 0)
        else
            std.fmt.allocPrintSentinel(allocator, "d:{d},{d}", .{ decimal.precision, decimal.scale }, 0),
        .date => |unit| allocator.dupeSentinel(u8, if (unit == .day) "tdD" else "tdm", 0),
        .time => |time| allocator.dupeSentinel(u8, switch (time.unit) {
            .second => "tts",
            .millisecond => "ttm",
            .microsecond => "ttu",
            .nanosecond => "ttn",
        }, 0),
        .timestamp => |timestamp| std.fmt.allocPrintSentinel(allocator, "ts{c}:{s}", .{ timeUnitChar(timestamp.unit), timestamp.zone }, 0),
        .fixed_binary => |width| std.fmt.allocPrintSentinel(allocator, "w:{d}", .{width}, 0),
        .binary => allocator.dupeSentinel(u8, "z", 0),
        .large_binary => allocator.dupeSentinel(u8, "Z", 0),
        .utf8 => allocator.dupeSentinel(u8, "u", 0),
        .large_utf8 => allocator.dupeSentinel(u8, "U", 0),
        .binary_view => allocator.dupeSentinel(u8, "vz", 0),
        .utf8_view => allocator.dupeSentinel(u8, "vu", 0),
        .list => allocator.dupeSentinel(u8, "+l", 0),
        .large_list => allocator.dupeSentinel(u8, "+L", 0),
        .struct_ => allocator.dupeSentinel(u8, "+s", 0),
        .map => allocator.dupeSentinel(u8, "+m", 0),
    };
}

fn timeUnitChar(unit: TimeUnit) u8 {
    return switch (unit) {
        .second => 's',
        .millisecond => 'm',
        .microsecond => 'u',
        .nanosecond => 'n',
    };
}

/// The IPC type of a C Data format string. The zone of a timestamp borrows
/// from `format`. Map key ordering comes from the schema flags, not the format.
fn fromFormat(format: []const u8) FormatError!Type {
    if (format.len == 1) return switch (format[0]) {
        'b' => .bool,
        'c' => .{ .int = .{ .bits = 8, .signed = true } },
        'C' => .{ .int = .{ .bits = 8, .signed = false } },
        's' => .{ .int = .{ .bits = 16, .signed = true } },
        'S' => .{ .int = .{ .bits = 16, .signed = false } },
        'i' => .{ .int = .{ .bits = 32, .signed = true } },
        'I' => .{ .int = .{ .bits = 32, .signed = false } },
        'l' => .{ .int = .{ .bits = 64, .signed = true } },
        'L' => .{ .int = .{ .bits = 64, .signed = false } },
        'e' => .{ .float = .half },
        'f' => .{ .float = .single },
        'g' => .{ .float = .double },
        'z' => .binary,
        'Z' => .large_binary,
        'u' => .utf8,
        'U' => .large_utf8,
        else => error.UnsupportedType,
    };
    if (std.mem.eql(u8, format, "vz")) return .binary_view;
    if (std.mem.eql(u8, format, "vu")) return .utf8_view;
    if (std.mem.eql(u8, format, "+l")) return .list;
    if (std.mem.eql(u8, format, "+L")) return .large_list;
    if (std.mem.eql(u8, format, "+s")) return .struct_;
    if (std.mem.eql(u8, format, "+m")) return .{ .map = .{ .keys_sorted = false } };
    if (std.mem.eql(u8, format, "tdD")) return .{ .date = .day };
    if (std.mem.eql(u8, format, "tdm")) return .{ .date = .millisecond };
    if (std.mem.eql(u8, format, "tts")) return .{ .time = .{ .unit = .second, .bits = 32 } };
    if (std.mem.eql(u8, format, "ttm")) return .{ .time = .{ .unit = .millisecond, .bits = 32 } };
    if (std.mem.eql(u8, format, "ttu")) return .{ .time = .{ .unit = .microsecond, .bits = 64 } };
    if (std.mem.eql(u8, format, "ttn")) return .{ .time = .{ .unit = .nanosecond, .bits = 64 } };
    if (std.mem.startsWith(u8, format, "w:")) {
        const width = std.fmt.parseInt(i32, format[2..], 10) catch return error.InvalidSchema;
        if (width <= 0) return error.InvalidSchema;
        return .{ .fixed_binary = width };
    }
    if (std.mem.startsWith(u8, format, "d:")) return decimalFromFormat(format[2..]);
    if (format.len >= 4 and std.mem.startsWith(u8, format, "ts") and format[3] == ':') {
        const unit: TimeUnit = switch (format[2]) {
            's' => .second,
            'm' => .millisecond,
            'u' => .microsecond,
            'n' => .nanosecond,
            else => return error.InvalidSchema,
        };
        return .{ .timestamp = .{ .unit = unit, .zone = format[4..] } };
    }
    return error.UnsupportedType;
}

fn decimalFromFormat(rest: []const u8) FormatError!Type {
    var parts = std.mem.splitScalar(u8, rest, ',');
    const precision_text = parts.next() orelse return error.InvalidSchema;
    const scale_text = parts.next() orelse return error.InvalidSchema;
    const size_text = parts.next();
    if (parts.next() != null) return error.InvalidSchema;
    const precision = std.fmt.parseInt(i32, precision_text, 10) catch return error.InvalidSchema;
    const scale = std.fmt.parseInt(i32, scale_text, 10) catch return error.InvalidSchema;
    const size: i32 = if (size_text) |text| blk: {
        if (std.mem.eql(u8, text, "256")) break :blk 256;
        if (std.mem.eql(u8, text, "128")) break :blk 128;
        return error.UnsupportedType;
    } else 128;
    const limit: i32 = if (size == 256) 76 else 38;
    if (precision < 1 or precision > limit) return error.InvalidSchema;
    return .{ .decimal = .{ .precision = precision, .scale = scale, .bits = size } };
}

// --- Writing ---

/// A record batch's nodes, buffers, and variadic buffer counts, as the message
/// names them. `codec` is the body compression, or null for none.
const Batch = struct {
    length: i64,
    nodes: []const FieldNode,
    buffers: []const BufferSpan,
    variadic: []const i64,
    codec: ?BodyCodec = null,
};

const FieldNode = struct { length: i64, null_count: i64 };
const BufferSpan = struct { offset: i64, length: i64 };

pub const BodyCodec = enum(u8) { lz4_frame = 0, zstd = 1 };

/// The IPC message header kinds, by their numbers in Message.fbs.
const HeaderKind = enum(u8) { none = 0, schema = 1, dictionary_batch = 2, record_batch = 3 };

const WrittenType = struct { id: TypeId, mark: usize };

fn writeType(builder: *Builder, t: Type) BuildError!WrittenType {
    return switch (t) {
        .bool => .{ .id = .bool, .mark = try builder.table(&.{}) },
        .int => |int| .{ .id = .int, .mark = try builder.table(&.{ .{ .i32 = int.bits }, .{ .u8 = @intFromBool(int.signed) } }) },
        .float => |precision| .{ .id = .floating_point, .mark = try builder.table(&.{.{ .i16 = @intCast(compat.enumToInt(precision)) }}) },
        .decimal => |decimal| .{ .id = .decimal, .mark = try builder.table(&.{ .{ .i32 = decimal.precision }, .{ .i32 = decimal.scale }, .{ .i32 = decimal.bits } }) },
        .date => |unit| .{ .id = .date, .mark = try builder.table(&.{.{ .i16 = @intCast(compat.enumToInt(unit)) }}) },
        .time => |time| .{ .id = .time, .mark = try builder.table(&.{ .{ .i16 = @intCast(compat.enumToInt(time.unit)) }, .{ .i32 = time.bits } }) },
        .timestamp => |timestamp| .{ .id = .timestamp, .mark = try builder.table(&.{ .{ .i16 = @intCast(compat.enumToInt(timestamp.unit)) }, .{ .ref = try builder.string(timestamp.zone) } }) },
        .fixed_binary => |width| .{ .id = .fixed_size_binary, .mark = try builder.table(&.{.{ .i32 = width }}) },
        .binary => .{ .id = .binary, .mark = try builder.table(&.{}) },
        .large_binary => .{ .id = .large_binary, .mark = try builder.table(&.{}) },
        .utf8 => .{ .id = .utf8, .mark = try builder.table(&.{}) },
        .large_utf8 => .{ .id = .large_utf8, .mark = try builder.table(&.{}) },
        .binary_view => .{ .id = .binary_view, .mark = try builder.table(&.{}) },
        .utf8_view => .{ .id = .utf8_view, .mark = try builder.table(&.{}) },
        .list => .{ .id = .list, .mark = try builder.table(&.{}) },
        .large_list => .{ .id = .large_list, .mark = try builder.table(&.{}) },
        .struct_ => .{ .id = .struct_, .mark = try builder.table(&.{}) },
        .map => |map| .{ .id = .map, .mark = try builder.table(&.{.{ .u8 = @intFromBool(map.keys_sorted) }}) },
    };
}

/// Writes a field table and its children, and returns its mark.
fn writeField(builder: *Builder, field: Field) (BuildError)!usize {
    const child_marks = try builder.allocator.alloc(usize, field.children.len);
    defer builder.allocator.free(child_marks);
    for (field.children, child_marks) |child, *mark| mark.* = try writeField(builder, child);
    const name = try builder.string(field.name);
    const type_table = try writeType(builder, field.type);
    const dictionary: Value = if (field.dictionary) |dictionary| .{ .ref = try writeDictionaryEncoding(builder, dictionary) } else .none;
    const children: Value = if (field.children.len == 0) .none else .{ .ref = try builder.referenceVector(child_marks) };
    return builder.table(&.{
        .{ .ref = name },
        .{ .u8 = @intFromBool(field.nullable) },
        .{ .u8 = compat.enumToInt(type_table.id) },
        .{ .ref = type_table.mark },
        dictionary,
        children,
    });
}

fn writeDictionaryEncoding(builder: *Builder, dictionary: Dictionary) BuildError!usize {
    const index = try writeType(builder, dictionary.index);
    return builder.table(&.{ .{ .i64 = dictionary.id }, .{ .ref = index.mark }, .{ .u8 = @intFromBool(dictionary.ordered) } });
}

/// Writes the batch table: length, nodes, buffers, the optional body
/// compression, and the variadic buffer counts.
fn writeBatch(builder: *Builder, batch: Batch) BuildError!usize {
    try builder.startVector(batch.nodes.len, 16, 8);
    var n = batch.nodes.len;
    while (n > 0) {
        n -= 1;
        _ = try builder.scalar(i64, batch.nodes[n].null_count);
        _ = try builder.scalar(i64, batch.nodes[n].length);
    }
    const nodes = try builder.endVector(batch.nodes.len);
    try builder.startVector(batch.buffers.len, 16, 8);
    var b = batch.buffers.len;
    while (b > 0) {
        b -= 1;
        _ = try builder.scalar(i64, batch.buffers[b].length);
        _ = try builder.scalar(i64, batch.buffers[b].offset);
    }
    const buffers = try builder.endVector(batch.buffers.len);
    const compression: Value = if (batch.codec) |codec| .{ .ref = try builder.table(&.{ .{ .u8 = compat.enumToInt(codec) }, .{ .u8 = 0 } }) } else .none;
    try builder.startVector(batch.variadic.len, 8, 8);
    var v = batch.variadic.len;
    while (v > 0) {
        v -= 1;
        _ = try builder.scalar(i64, batch.variadic[v]);
    }
    const variadic = try builder.endVector(batch.variadic.len);
    return builder.table(&.{ .{ .i64 = batch.length }, .{ .ref = nodes }, .{ .ref = buffers }, compression, .{ .ref = variadic } });
}

/// Where a message sits in an IPC file: the offset of its continuation marker,
/// the length of its prefix and padded metadata, and the length of its body.
const Block = struct {
    offset: i64,
    metadata_length: i32,
    body_length: i64,
};

/// The footer of an IPC file: the version, the schema, and the blocks of the
/// dictionary and record batch messages, owned by the caller.
fn footerBytes(allocator: std.mem.Allocator, fields: []const Field, dictionaries: []const Block, records: []const Block) ![]u8 {
    var builder = Builder.init(allocator);
    defer builder.deinit();
    const schema = try writeSchemaTable(&builder, fields);
    const dictionary_vector = try writeBlocks(&builder, dictionaries);
    const record_vector = try writeBlocks(&builder, records);
    const root = try builder.table(&.{
        .{ .i16 = metadata_version },
        .{ .ref = schema },
        .{ .ref = dictionary_vector },
        .{ .ref = record_vector },
    });
    return builder.finish(root);
}

/// Writes a vector of blocks: each is 24 bytes, its offset, its 32-bit metadata
/// length with four bytes of padding, and its body length.
fn writeBlocks(builder: *Builder, blocks: []const Block) BuildError!usize {
    try builder.startVector(blocks.len, 24, 8);
    var i = blocks.len;
    while (i > 0) {
        i -= 1;
        _ = try builder.scalar(i64, blocks[i].body_length);
        _ = try builder.scalar(i64, blocks[i].metadata_length);
        _ = try builder.scalar(i64, blocks[i].offset);
    }
    return builder.endVector(blocks.len);
}

/// The footer's tables, read from a finished footer buffer.
const FooterView = struct {
    schema: Table,
    dictionaries: Vector,
    records: Vector,

    pub fn decode(bytes: []const u8) DecodeError!FooterView {
        const root = try Table.root(bytes);
        const version = try root.scalar(i16, 0, 0);
        if (version < oldest_metadata_version or version > metadata_version) return error.UnsupportedType;
        const schema = (try root.table(1)) orelse return error.InvalidSchema;
        return .{
            .schema = schema,
            .dictionaries = (try root.vector(2)) orelse .{ .bytes = bytes, .start = 0, .count = 0 },
            .records = (try root.vector(3)) orelse .{ .bytes = bytes, .start = 0, .count = 0 },
        };
    }

    /// The dictionary block at `index`.
    pub fn dictionary(self: FooterView, index: usize) ParseError!Block {
        return blockAt(self.dictionaries, index);
    }

    /// The record batch block at `index`.
    pub fn record(self: FooterView, index: usize) ParseError!Block {
        return blockAt(self.records, index);
    }
};

fn blockAt(vector: Vector, index: usize) ParseError!Block {
    const pos = try vector.at(index, 24);
    const bytes = vector.bytes;
    return .{
        .offset = std.mem.readInt(i64, bytes[pos..][0..8], .little),
        .metadata_length = std.mem.readInt(i32, bytes[pos + 8 ..][0..4], .little),
        .body_length = std.mem.readInt(i64, bytes[pos + 16 ..][0..8], .little),
    };
}

/// The bytes of a message's metadata, padded to eight bytes, owned by the caller.
fn writeMessage(allocator: std.mem.Allocator, header: HeaderKind, body_length: i64, build: anytype) ![]u8 {
    var builder = Builder.init(allocator);
    defer builder.deinit();
    const header_mark = try build.write(&builder);
    const message = try builder.table(&.{
        .{ .i16 = metadata_version },
        .{ .u8 = compat.enumToInt(header) },
        .{ .ref = header_mark },
        .{ .i64 = body_length },
    });
    return builder.finish(message);
}

/// Writes the schema table of the top-level `fields`, and returns its mark.
fn writeSchemaTable(builder: *Builder, fields: []const Field) BuildError!usize {
    const marks = try builder.allocator.alloc(usize, fields.len);
    defer builder.allocator.free(marks);
    for (fields, marks) |field, *mark| mark.* = try writeField(builder, field);
    const vector = try builder.referenceVector(marks);
    return builder.table(&.{ .none, .{ .ref = vector } });
}

/// The schema message: the top-level fields of a struct schema.
const SchemaHeader = struct {
    fields: []const Field,

    fn write(self: SchemaHeader, builder: *Builder) BuildError!usize {
        return writeSchemaTable(builder, self.fields);
    }
};

fn schemaMessage(allocator: std.mem.Allocator, fields: []const Field) ![]u8 {
    return writeMessage(allocator, .schema, 0, SchemaHeader{ .fields = fields });
}

/// A record batch message for a body of `body_length` bytes.
const RecordHeader = struct {
    batch: Batch,

    fn write(self: RecordHeader, builder: *Builder) BuildError!usize {
        return writeBatch(builder, self.batch);
    }
};

fn recordBatchMessage(allocator: std.mem.Allocator, batch: Batch, body_length: i64) ![]u8 {
    return writeMessage(allocator, .record_batch, body_length, RecordHeader{ .batch = batch });
}

/// A dictionary batch message: the entries of dictionary `id`, one column.
const DictionaryHeader = struct {
    id: i64,
    batch: Batch,

    fn write(self: DictionaryHeader, builder: *Builder) BuildError!usize {
        const data = try writeBatch(builder, self.batch);
        return builder.table(&.{ .{ .i64 = self.id }, .{ .ref = data }, .none });
    }
};

fn dictionaryBatchMessage(allocator: std.mem.Allocator, id: i64, batch: Batch, body_length: i64) ![]u8 {
    return writeMessage(allocator, .dictionary_batch, body_length, DictionaryHeader{ .id = id, .batch = batch });
}

// --- Reading ---

/// The enum member with the stored number `value`, or an unsupported type when
/// the number names none.
fn enumOf(comptime E: type, value: anytype) FormatError!E {
    return std.enums.fromInt(E, value) orelse error.UnsupportedType;
}

/// A decoded message: the header table of its kind, and the body length.
const Message = struct {
    kind: HeaderKind,
    header: Table,
    body_length: i64,
};

fn readMessage(bytes: []const u8) DecodeError!Message {
    const root = try Table.root(bytes);
    const version = try root.scalar(i16, 0, 0);
    if (version < oldest_metadata_version or version > metadata_version) return error.UnsupportedType;
    const kind: HeaderKind = enumOf(HeaderKind, try root.scalar(u8, 1, 0)) catch return error.UnsupportedType;
    if (kind == .none) return error.InvalidSchema;
    const header = (try root.table(2)) orelse return error.InvalidSchema;
    const body_length = try root.scalar(i64, 3, 0);
    if (body_length < 0) return error.InvalidSchema;
    return .{ .kind = kind, .header = header, .body_length = body_length };
}

/// The fields of a schema message's header, decoded into `arena`.
fn decodeFields(arena: std.mem.Allocator, header: Table) DecodeError![]Field {
    const vector = (try header.vector(1)) orelse return error.InvalidSchema;
    return decodeFieldVector(arena, vector, 0);
}

fn decodeFieldVector(arena: std.mem.Allocator, vector: Vector, depth: usize) DecodeError![]Field {
    if (depth > max_depth) return error.UnsupportedType;
    try vector.requireExtent(4);
    const fields = try arena.alloc(Field, vector.count);
    for (fields, 0..) |*field, i| field.* = try decodeField(arena, try vector.table(i), depth);
    return fields;
}

/// The maximum nesting of fields; deeper schemas are refused.
const max_depth = 64;

fn decodeField(arena: std.mem.Allocator, table: Table, depth: usize) DecodeError!Field {
    const name = (try table.string(0)) orelse "";
    const nullable = (try table.scalar(u8, 1, 0)) != 0;
    const type_id = enumOf(TypeId, try table.scalar(u8, 2, 0)) catch return error.UnsupportedType;
    const type_table = (try table.table(3)) orelse return error.InvalidSchema;
    const t = try decodeType(arena, type_id, type_table);
    var dictionary: ?Dictionary = null;
    if (try table.table(4)) |encoding| {
        const index_table = (try encoding.table(1)) orelse return error.InvalidSchema;
        const index = try decodeType(arena, .int, index_table);
        if (index != .int) return error.InvalidSchema;
        dictionary = .{ .id = try encoding.scalar(i64, 0, 0), .index = index, .ordered = (try encoding.scalar(u8, 2, 0)) != 0 };
    }
    const children: []const Field = if (try table.vector(5)) |vector| try decodeFieldVector(arena, vector, depth + 1) else &.{};
    if (!t.takesChildren(children.len)) return error.InvalidSchema;
    return .{
        .name = try arena.dupe(u8, name),
        .nullable = nullable,
        .type = t,
        .dictionary = dictionary,
        .children = children,
    };
}

fn decodeType(arena: std.mem.Allocator, id: TypeId, table: Table) DecodeError!Type {
    return switch (id) {
        .bool => .bool,
        .int => blk: {
            const size = try table.scalar(i32, 0, 0);
            if (size != 8 and size != 16 and size != 32 and size != 64) return error.UnsupportedType;
            break :blk .{ .int = .{ .bits = @intCast(size), .signed = (try table.scalar(u8, 1, 0)) != 0 } };
        },
        .floating_point => .{ .float = enumOf(Precision, try table.scalar(u16, 0, 0)) catch return error.UnsupportedType },
        .decimal => blk: {
            const size = try table.scalar(i32, 2, 128);
            if (size != 128 and size != 256) return error.UnsupportedType;
            const precision = try table.scalar(i32, 0, 0);
            const limit: i32 = if (size == 256) 76 else 38;
            if (precision < 1 or precision > limit) return error.InvalidSchema;
            break :blk .{ .decimal = .{ .precision = precision, .scale = try table.scalar(i32, 1, 0), .bits = size } };
        },
        .date => .{ .date = enumOf(DateUnit, try table.scalar(u16, 0, 1)) catch return error.UnsupportedType },
        .time => blk: {
            const unit = enumOf(TimeUnit, try table.scalar(u16, 0, 1)) catch return error.UnsupportedType;
            const size = try table.scalar(i32, 1, 32);
            const valid = switch (unit) {
                .second, .millisecond => size == 32,
                .microsecond, .nanosecond => size == 64,
            };
            if (!valid) return error.InvalidSchema;
            break :blk .{ .time = .{ .unit = unit, .bits = size } };
        },
        .timestamp => blk: {
            const unit = enumOf(TimeUnit, try table.scalar(u16, 0, 0)) catch return error.UnsupportedType;
            const zone = (try table.string(1)) orelse "";
            break :blk .{ .timestamp = .{ .unit = unit, .zone = try arena.dupe(u8, zone) } };
        },
        .fixed_size_binary => blk: {
            const width = try table.scalar(i32, 0, 0);
            if (width <= 0) return error.InvalidSchema;
            break :blk .{ .fixed_binary = width };
        },
        .binary => .binary,
        .large_binary => .large_binary,
        .utf8 => .utf8,
        .large_utf8 => .large_utf8,
        .binary_view => .binary_view,
        .utf8_view => .utf8_view,
        .list => .list,
        .large_list => .large_list,
        .struct_ => .struct_,
        .map => .{ .map = .{ .keys_sorted = (try table.scalar(u8, 0, 0)) != 0 } },
        .null => error.UnsupportedType,
    };
}

/// The nodes and buffers of a record or dictionary batch header.
const BatchView = struct {
    length: i64,
    nodes: Vector,
    buffers: Vector,
    variadic: ?Vector,
    codec: ?BodyCodec,

    pub fn decode(table: Table) DecodeError!BatchView {
        const length = try table.scalar(i64, 0, 0);
        if (length < 0) return error.InvalidSchema;
        const nodes = (try table.vector(1)) orelse return error.InvalidSchema;
        const buffers = (try table.vector(2)) orelse return error.InvalidSchema;
        const codec: ?BodyCodec = if (try table.table(3)) |compression| blk: {
            if ((try compression.scalar(u8, 1, 0)) != 0) return error.UnsupportedType;
            break :blk enumOf(BodyCodec, try compression.scalar(u8, 0, 0)) catch return error.UnsupportedType;
        } else null;
        return .{ .length = length, .nodes = nodes, .buffers = buffers, .variadic = try table.vector(4), .codec = codec };
    }

    pub fn node(self: BatchView, index: usize) ParseError!FieldNode {
        const pos = try self.nodes.at(index, 16);
        const bytes = self.nodes.bytes;
        return .{
            .length = std.mem.readInt(i64, bytes[pos..][0..8], .little),
            .null_count = std.mem.readInt(i64, bytes[pos + 8 ..][0..8], .little),
        };
    }

    pub fn buffer(self: BatchView, index: usize) ParseError!BufferSpan {
        const pos = try self.buffers.at(index, 16);
        const bytes = self.buffers.bytes;
        return .{
            .offset = std.mem.readInt(i64, bytes[pos..][0..8], .little),
            .length = std.mem.readInt(i64, bytes[pos + 8 ..][0..8], .little),
        };
    }

    /// The variadic buffer count of the view field at `index`, or zero when absent.
    pub fn variadicCount(self: BatchView, index: usize) ParseError!i64 {
        const vector = self.variadic orelse return 0;
        const pos = try vector.at(index, 8);
        return std.mem.readInt(i64, vector.bytes[pos..][0..8], .little);
    }
};

/// The id, the batch, and whether the entries replace (false) or extend the dictionary.
const DictionaryView = struct {
    id: i64,
    batch: BatchView,
    is_delta: bool,

    pub fn decode(table: Table) DecodeError!DictionaryView {
        const data = (try table.table(1)) orelse return error.InvalidSchema;
        return .{
            .id = try table.scalar(i64, 0, 0),
            .batch = try BatchView.decode(data),
            .is_delta = (try table.scalar(u8, 2, 0)) != 0,
        };
    }
};

/// The byte width of one value of a fixed-width type.
fn fixedWidth(t: Type) error{UnsupportedType}!usize {
    return switch (t) {
        .bool => error.UnsupportedType,
        .int => |int| int.bits / 8,
        .float => |precision| switch (precision) {
            .half => 2,
            .single => 4,
            .double => 8,
        },
        .decimal => |decimal| @intCast(@divExact(decimal.bits, 8)),
        .date => |unit| if (unit == .day) 4 else 8,
        .time => |time| @intCast(@divExact(time.bits, 8)),
        .timestamp => 8,
        .fixed_binary => |width| @intCast(width),
        else => error.UnsupportedType,
    };
}

// --- Flatbuffers ---

const BuildError = error{ OutOfMemory, Overflow };
const ParseError = error{InvalidFlatbuffer};

/// The most fields one table may declare.
const max_fields = 8;

/// One field of a table, in declaration order. `none` leaves the field absent,
/// which a reader sees as the field's default.
const Value = union(enum) {
    none,
    u8: u8,
    i16: i16,
    i32: i32,
    i64: i64,
    /// A table, string, or vector written earlier, named by its mark.
    ref: usize,
};

const Builder = struct {
    allocator: std.mem.Allocator,
    /// The result in reverse: the last byte of the result is first.
    reversed: std.ArrayList(u8) = .empty,

    pub fn init(allocator: std.mem.Allocator) Builder {
        return .{ .allocator = allocator };
    }

    pub fn deinit(self: *Builder) void {
        self.reversed.deinit(self.allocator);
        self.* = undefined;
    }

    /// The number of bytes written so far: the distance of the last byte from the
    /// end of the result.
    pub fn mark(self: *const Builder) usize {
        return self.reversed.items.len;
    }

    /// Writes zeros so that an object of `size` bytes written next ends on a
    /// multiple of `alignment`.
    fn pad(self: *Builder, alignment: usize, size: usize) BuildError!void {
        const zeros = (alignment - (self.mark() + size) % alignment) % alignment;
        for (0..zeros) |_| try self.reversed.append(self.allocator, 0);
    }

    fn appendLe(self: *Builder, comptime T: type, value: T) BuildError!usize {
        var bytes: [@sizeOf(T)]u8 = undefined;
        std.mem.writeInt(T, &bytes, value, .little);
        var i = bytes.len;
        while (i > 0) {
            i -= 1;
            try self.reversed.append(self.allocator, bytes[i]);
        }
        return self.mark();
    }

    /// Writes a scalar aligned to its own size and returns its mark.
    pub fn scalar(self: *Builder, comptime T: type, value: T) BuildError!usize {
        try self.pad(@sizeOf(T), @sizeOf(T));
        return self.appendLe(T, value);
    }

    /// Writes a 32-bit reference to the object named by `target`, which is written.
    fn reference(self: *Builder, target: usize) BuildError!usize {
        try self.pad(4, 4);
        const distance = std.math.cast(u32, self.mark() + 4 - target) orelse return error.Overflow;
        return self.appendLe(u32, distance);
    }

    /// Writes a string as a length, its bytes, and a terminating zero.
    pub fn string(self: *Builder, text: []const u8) BuildError!usize {
        const length = std.math.cast(u32, text.len) orelse return error.Overflow;
        try self.pad(4, text.len + 1 + 4);
        try self.reversed.append(self.allocator, 0);
        var i = text.len;
        while (i > 0) {
            i -= 1;
            try self.reversed.append(self.allocator, text[i]);
        }
        return self.appendLe(u32, length);
    }

    /// Writes a table whose fields are `values` in declaration order, and returns
    /// its mark. Its vtable is written after it, at lower addresses.
    pub fn table(self: *Builder, values: []const Value) BuildError!usize {
        std.debug.assert(values.len <= max_fields);
        var slots: [max_fields]usize = @splat(0);
        var sizes: [max_fields]usize = @splat(0);
        var i = values.len;
        while (i > 0) {
            i -= 1;
            switch (values[i]) {
                .none => {},
                .u8 => |v| {
                    slots[i] = try self.scalar(u8, v);
                    sizes[i] = 1;
                },
                .i16 => |v| {
                    slots[i] = try self.scalar(i16, v);
                    sizes[i] = 2;
                },
                .i32 => |v| {
                    slots[i] = try self.scalar(i32, v);
                    sizes[i] = 4;
                },
                .i64 => |v| {
                    slots[i] = try self.scalar(i64, v);
                    sizes[i] = 8;
                },
                .ref => |target| {
                    slots[i] = try self.reference(target);
                    sizes[i] = 4;
                },
            }
        }
        // The soffset is a placeholder until the vtable's position is known.
        try self.pad(4, 4);
        const table_mark = try self.appendLe(i32, 0);
        var table_size: usize = 4;
        for (values, 0..) |value, field| {
            if (value == .none) continue;
            table_size = @max(table_size, table_mark - slots[field] + sizes[field]);
        }
        const count = values.len;
        try self.pad(2, 2 * (count + 2));
        var field = count;
        while (field > 0) {
            field -= 1;
            const offset: u16 = if (values[field] == .none) 0 else std.math.cast(u16, table_mark - slots[field]) orelse return error.Overflow;
            _ = try self.appendLe(u16, offset);
        }
        _ = try self.appendLe(u16, std.math.cast(u16, table_size) orelse return error.Overflow);
        const vtable_mark = try self.appendLe(u16, @intCast(2 * (count + 2)));
        const soffset = std.math.cast(i32, @as(isize, @intCast(vtable_mark)) - @as(isize, @intCast(table_mark))) orelse return error.Overflow;
        self.patch(table_mark, @bitCast(soffset));
        return table_mark;
    }

    /// Starts a vector of `count` elements of `size` bytes, aligned to
    /// `alignment` (4 or 8). The elements are then written last to first, and
    /// `endVector` writes the count.
    pub fn startVector(self: *Builder, count: usize, size: usize, alignment: usize) BuildError!void {
        std.debug.assert(alignment == 4 or alignment == 8);
        const bytes = std.math.mul(usize, count, size) catch return error.Overflow;
        try self.pad(alignment, bytes);
    }

    pub fn endVector(self: *Builder, count: usize) BuildError!usize {
        return self.appendLe(u32, std.math.cast(u32, count) orelse return error.Overflow);
    }

    /// Writes a vector of references, which are written already, and returns its mark.
    pub fn referenceVector(self: *Builder, targets: []const usize) BuildError!usize {
        try self.startVector(targets.len, 4, 4);
        var i = targets.len;
        while (i > 0) {
            i -= 1;
            _ = try self.reference(targets[i]);
        }
        return self.endVector(targets.len);
    }

    /// Writes the root reference and returns the finished bytes, owned by the
    /// caller. The result is a multiple of eight bytes long.
    pub fn finish(self: *Builder, root: usize) BuildError![]u8 {
        try self.pad(8, 4);
        _ = try self.reference(root);
        const size = self.mark();
        const out = try self.allocator.alloc(u8, size);
        for (out, 0..) |*byte, i| byte.* = self.reversed.items[size - 1 - i];
        return out;
    }

    /// Overwrites the four bytes of the scalar whose mark is `mark`.
    fn patch(self: *Builder, mark_value: usize, value: u32) void {
        var bytes: [4]u8 = undefined;
        std.mem.writeInt(u32, &bytes, value, .little);
        for (bytes, 0..) |byte, k| self.reversed.items[mark_value - 1 - k] = byte;
    }
};

/// A table read from a finished buffer. Every access is checked against the
/// buffer, and an absent field is `null`.
const Table = struct {
    bytes: []const u8,
    /// The position of the table's first byte, its soffset.
    pos: usize,
    /// The position of its vtable.
    vtable: usize,
    vtable_size: usize,
    table_size: usize,

    /// The table at the root of a finished buffer.
    pub fn root(bytes: []const u8) ParseError!Table {
        const pos = try readAt(u32, bytes, 0);
        return tableAt(bytes, pos);
    }

    fn tableAt(bytes: []const u8, pos: usize) ParseError!Table {
        const soffset = try readAt(i32, bytes, pos);
        const vtable = std.math.cast(usize, @as(isize, @intCast(pos)) - soffset) orelse return error.InvalidFlatbuffer;
        const vtable_size = try readAt(u16, bytes, vtable);
        const table_size = try readAt(u16, bytes, vtable + 2);
        if (vtable_size < 4 or vtable_size % 2 != 0 or table_size < 4) return error.InvalidFlatbuffer;
        if (vtable_size > bytes.len - vtable) return error.InvalidFlatbuffer;
        if (table_size > bytes.len - pos) return error.InvalidFlatbuffer;
        return .{ .bytes = bytes, .pos = pos, .vtable = vtable, .vtable_size = vtable_size, .table_size = table_size };
    }

    /// The position of field `id` when it is present, after checking that its
    /// `size` bytes lie inside the table.
    fn fieldPos(self: Table, id: usize, size: usize) ParseError!?usize {
        const entry = 4 + 2 * id;
        if (entry + 2 > self.vtable_size) return null;
        const offset = try readAt(u16, self.bytes, self.vtable + entry);
        if (offset == 0) return null;
        if (@as(usize, offset) + size > self.table_size) return error.InvalidFlatbuffer;
        return self.pos + offset;
    }

    /// A scalar field, or `default` when it is absent.
    pub fn scalar(self: Table, comptime T: type, id: usize, default: T) ParseError!T {
        const pos = (try self.fieldPos(id, @sizeOf(T))) orelse return default;
        return readAt(T, self.bytes, pos);
    }

    /// A table field, or `null` when it is absent.
    pub fn table(self: Table, id: usize) ParseError!?Table {
        const pos = (try self.fieldPos(id, 4)) orelse return null;
        return try tableAt(self.bytes, try followReference(self.bytes, pos));
    }

    /// A string field, or `null` when it is absent.
    pub fn string(self: Table, id: usize) ParseError!?[]const u8 {
        const pos = (try self.fieldPos(id, 4)) orelse return null;
        const at = try followReference(self.bytes, pos);
        const length = try readAt(u32, self.bytes, at);
        return try sliceAt(self.bytes, at + 4, length);
    }

    /// A vector field, or `null` when it is absent.
    pub fn vector(self: Table, id: usize) ParseError!?Vector {
        const pos = (try self.fieldPos(id, 4)) orelse return null;
        const at = try followReference(self.bytes, pos);
        const count = try readAt(u32, self.bytes, at);
        return .{ .bytes = self.bytes, .start = at + 4, .count = count };
    }
};

/// A vector read from a finished buffer: `count` elements from `start`.
const Vector = struct {
    bytes: []const u8,
    start: usize,
    count: usize,

    /// The position of element `index` of `size` bytes, after checking that the
    /// element lies inside the buffer.
    pub fn at(self: Vector, index: usize, size: usize) ParseError!usize {
        if (index >= self.count) return error.InvalidFlatbuffer;
        const pos = std.math.add(usize, self.start, std.math.mul(usize, index, size) catch return error.InvalidFlatbuffer) catch return error.InvalidFlatbuffer;
        _ = try sliceAt(self.bytes, pos, size);
        return pos;
    }

    /// Checks that all `count` elements of `size` bytes lie inside the buffer. A
    /// caller that allocates one slot per element checks this first, so a damaged
    /// count cannot reserve more memory than the buffer holds.
    pub fn requireExtent(self: Vector, size: usize) ParseError!void {
        const total = std.math.mul(usize, self.count, size) catch return error.InvalidFlatbuffer;
        _ = try sliceAt(self.bytes, self.start, total);
    }

    /// The table element `index`.
    pub fn table(self: Vector, index: usize) ParseError!Table {
        const pos = try self.at(index, 4);
        return Table.tableAt(self.bytes, try followReference(self.bytes, pos));
    }

    /// The string element `index`.
    pub fn string(self: Vector, index: usize) ParseError![]const u8 {
        const pos = try self.at(index, 4);
        const at_pos = try followReference(self.bytes, pos);
        const length = try readAt(u32, self.bytes, at_pos);
        return sliceAt(self.bytes, at_pos + 4, length);
    }
};

/// The position a 32-bit reference at `pos` points to. A reference moves forward
/// and stays in the buffer, so following references always ends.
fn followReference(bytes: []const u8, pos: usize) ParseError!usize {
    const distance = try readAt(u32, bytes, pos);
    if (distance == 0) return error.InvalidFlatbuffer;
    const target = std.math.add(usize, pos, distance) catch return error.InvalidFlatbuffer;
    if (target >= bytes.len) return error.InvalidFlatbuffer;
    return target;
}

fn readAt(comptime T: type, bytes: []const u8, pos: usize) ParseError!T {
    const slice = try sliceAt(bytes, pos, @sizeOf(T));
    return std.mem.readInt(T, slice[0..@sizeOf(T)], .little);
}

fn sliceAt(bytes: []const u8, pos: usize, length: usize) ParseError![]const u8 {
    const end = std.math.add(usize, pos, length) catch return error.InvalidFlatbuffer;
    if (end > bytes.len) return error.InvalidFlatbuffer;
    return bytes[pos..end];
}

// --- Body compression ---

const EncodeError = error{ OutOfMemory, CompressionFailed };
const BodyError = error{ OutOfMemory, InvalidBody, BodyTooLarge };

/// Zstandard level of written buffers: the fastest level, since each buffer is
/// compressed once, as the batch is written.
const zstd_level = 1;

const stored: i64 = -1;

fn compressBound(codec: BodyCodec, length: usize) usize {
    return switch (codec) {
        .zstd => codec_mod.ZSTD_compressBound(length),
        .lz4_frame => codec_mod.LZ4F_compressFrameBound(length, null),
    };
}

/// Compresses `src` into `dst`, which holds at least `compressBound`, and returns
/// the compressed size.
fn compressInto(codec: BodyCodec, dst: []u8, src: []const u8) EncodeError!usize {
    const size = switch (codec) {
        .zstd => codec_mod.ZSTD_compress(dst.ptr, dst.len, src.ptr, src.len, zstd_level),
        .lz4_frame => codec_mod.LZ4F_compressFrame(dst.ptr, dst.len, src.ptr, src.len, null),
    };
    const failed = switch (codec) {
        .zstd => codec_mod.ZSTD_isError(size) != 0,
        .lz4_frame => codec_mod.LZ4F_isError(size) != 0,
    };
    if (failed) return error.CompressionFailed;
    return size;
}

/// Decompresses `src` into `dst`, which must be filled exactly.
fn decompressInto(codec: BodyCodec, dst: []u8, src: []const u8) BodyError!void {
    switch (codec) {
        .zstd => {
            const size = codec_mod.ZSTD_decompress(dst.ptr, dst.len, src.ptr, src.len);
            if (codec_mod.ZSTD_isError(size) != 0 or size != dst.len) return error.InvalidBody;
        },
        .lz4_frame => try decompressFrame(dst, src),
    }
}

/// Decodes one LZ4 frame, which must end exactly at the end of `src` and fill `dst`.
fn decompressFrame(dst: []u8, src: []const u8) BodyError!void {
    var context: ?*anyopaque = null;
    if (codec_mod.LZ4F_createDecompressionContext(&context, codec_mod.lz4f_version) != 0) return error.OutOfMemory;
    defer _ = codec_mod.LZ4F_freeDecompressionContext(context);
    var written: usize = 0;
    var consumed: usize = 0;
    while (true) {
        var out_size: usize = dst.len - written;
        var in_size: usize = src.len - consumed;
        const hint = codec_mod.LZ4F_decompress(context, dst[written..].ptr, &out_size, src[consumed..].ptr, &in_size, null);
        if (codec_mod.LZ4F_isError(hint) != 0) return error.InvalidBody;
        written += out_size;
        consumed += in_size;
        if (hint == 0) break;
        // Output is full, or input is spent, and the frame has more to give.
        if (out_size == 0 and in_size == 0) return error.InvalidBody;
    }
    if (written != dst.len or consumed != src.len) return error.InvalidBody;
}

/// Compresses the buffers of a body in place of their bytes. `pieces` is
/// replaced by the encoded pieces, which live in `scratch` and are freed with it.
fn encodePieces(allocator: std.mem.Allocator, codec: BodyCodec, pieces: [][]const u8, scratch: *std.ArrayList([]u8)) EncodeError!void {
    for (pieces) |*piece| {
        if (piece.len == 0) continue;
        const bound = @max(compressBound(codec, piece.len), piece.len);
        // The slot is reserved before the buffer exists, so no failure can leave the buffer unowned.
        try scratch.ensureUnusedCapacity(allocator, 1);
        const out = try allocator.alloc(u8, 8 + bound);
        scratch.appendAssumeCapacity(out);
        const size = compressInto(codec, out[8..], piece.*) catch |err| switch (err) {
            error.CompressionFailed => null,
            else => return err,
        };
        if (size) |compressed| if (compressed < piece.len) {
            std.mem.writeInt(i64, out[0..8], @intCast(piece.len), .little);
            piece.* = out[0 .. 8 + compressed];
            continue;
        };
        std.mem.writeInt(i64, out[0..8], stored, .little);
        @memcpy(out[8..][0..piece.len], piece.*);
        piece.* = out[0 .. 8 + piece.len];
    }
}

/// Decodes the buffers of a compressed body into one new aligned body. Each span
/// is rewritten to name its decoded bytes. The decoded size of all buffers is
/// checked against `limit` before anything is allocated.
fn decodeBody(allocator: std.mem.Allocator, codec: BodyCodec, compressed: []const u8, spans: []BufferSpan, limit: usize) BodyError![]align(8) u8 {
    var total: usize = 0;
    for (spans) |span| {
        const size = try storedSize(compressed, span);
        if (size.length == 0) continue;
        total = std.mem.alignForward(usize, total, 8);
        total = std.math.add(usize, total, size.length) catch return error.BodyTooLarge;
        if (total > limit) return error.BodyTooLarge;
    }
    const bytes = try allocator.alignedAlloc(u8, .@"8", total);
    errdefer allocator.free(bytes);
    var position: usize = 0;
    for (spans) |*span| {
        const size = try storedSize(compressed, span.*);
        if (size.length == 0) {
            span.* = .{ .offset = 0, .length = 0 };
            continue;
        }
        position = std.mem.alignForward(usize, position, 8);
        const out = bytes[position..][0..size.length];
        const body = compressed[size.start..size.end];
        if (size.stored) {
            @memcpy(out, body);
        } else {
            try decompressInto(codec, out, body);
        }
        span.* = .{ .offset = @intCast(position), .length = @intCast(size.length) };
        position += size.length;
    }
    return bytes;
}

const Stored = struct {
    /// The bytes of the encoded buffer, after the prefix when it has one.
    start: usize,
    end: usize,
    /// The decoded length.
    length: usize,
    stored: bool,
};

/// Reads the prefix of the buffer at `span`, after checking that the buffer lies
/// inside the body.
fn storedSize(compressed: []const u8, span: BufferSpan) BodyError!Stored {
    if (span.offset < 0 or span.length < 0) return error.InvalidBody;
    const offset: usize = @intCast(span.offset);
    const length: usize = @intCast(span.length);
    const end = std.math.add(usize, offset, length) catch return error.InvalidBody;
    if (end > compressed.len) return error.InvalidBody;
    if (length == 0) return .{ .start = offset, .end = offset, .length = 0, .stored = true };
    if (length < 8) return error.InvalidBody;
    const prefix = std.mem.readInt(i64, compressed[offset..][0..8], .little);
    if (prefix == stored) return .{ .start = offset + 8, .end = end, .length = length - 8, .stored = true };
    if (prefix < 0) return error.InvalidBody;
    return .{ .start = offset + 8, .end = end, .length = @intCast(prefix), .stored = false };
}

// --- Tests ---

/// A dictionary batch message for dictionary 0 with `isDelta` set: no rows,
/// and empty node and buffer lists.
const DeltaDictionaryHeader = struct {
    pub fn write(_: DeltaDictionaryHeader, builder: *Builder) BuildError!usize {
        try builder.startVector(0, 16, 8);
        const nodes = try builder.endVector(0);
        try builder.startVector(0, 16, 8);
        const buffers = try builder.endVector(0);
        const data = try builder.table(&.{ .{ .i64 = 0 }, .{ .ref = nodes }, .{ .ref = buffers } });
        return builder.table(&.{ .{ .i64 = 0 }, .{ .ref = data }, .{ .u8 = 1 } });
    }
};

/// Appends `metadata` as an encapsulated message with no body.
fn appendMessage(bytes: *std.ArrayList(u8), allocator: std.mem.Allocator, metadata: []const u8) !void {
    try bytes.appendSlice(allocator, &std.mem.toBytes(@as(u32, 0xFFFF_FFFF)));
    try bytes.appendSlice(allocator, &std.mem.toBytes(@as(u32, @intCast(metadata.len))));
    try bytes.appendSlice(allocator, metadata);
}

test "[failure] - [IPC reader]: a delta dictionary batch is refused by name" {
    const gpa = std.testing.allocator;
    const fields = [_]Field{.{ .name = "s", .nullable = true, .type = .utf8, .dictionary = .{ .id = 0, .index = .{ .int = .{ .bits = 32, .signed = true } }, .ordered = false } }};
    const schema = try schemaMessage(gpa, &fields);
    defer gpa.free(schema);
    const delta = try writeMessage(gpa, .dictionary_batch, 0, DeltaDictionaryHeader{});
    defer gpa.free(delta);
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(gpa);
    try appendMessage(&bytes, gpa, schema);
    try appendMessage(&bytes, gpa, delta);
    var source = std.Io.Reader.fixed(bytes.items);
    var reader = try StreamReader.init(gpa, &source, .{});
    defer reader.deinit();
    try std.testing.expectError(error.UnsupportedType, reader.nextArray());
}

test "[unit] - [format]: type names round trip through the C Data formats" {
    const gpa = std.testing.allocator;
    const formats = [_][]const u8{ "c", "C", "i", "L", "e", "g", "tdD", "tdm", "ttn", "tsm:UTC", "tsu:", "w:16", "d:38,9", "d:76,2,256", "z", "U", "vu", "+m", "+L" };
    for (formats) |format| {
        const t = try fromFormat(format);
        const back = try formatOf(gpa, t);
        defer gpa.free(back);
        try std.testing.expectEqualStrings(format, back);
    }
}

test "[failure] - [format]: unknown and invalid formats are named errors" {
    try std.testing.expectError(error.UnsupportedType, fromFormat("+w:4"));
    try std.testing.expectError(error.UnsupportedType, fromFormat("n"));
    try std.testing.expectError(error.InvalidSchema, fromFormat("w:0"));
    try std.testing.expectError(error.InvalidSchema, fromFormat("d:39,2"));
    try std.testing.expectError(error.InvalidSchema, fromFormat("tsx:UTC"));
}

test "[failure] - [format]: a schema field with children that its type does not take is refused" {
    const gpa = std.testing.allocator;
    // Type ids of Schema.fbs: Utf8 5, Bool 6, List 12, Struct 13.
    const cases = [_]struct { id: u8, children: usize, valid: bool }{
        .{ .id = 5, .children = 0, .valid = true },   .{ .id = 5, .children = 1, .valid = false },
        .{ .id = 12, .children = 0, .valid = false }, .{ .id = 12, .children = 1, .valid = true },
        .{ .id = 12, .children = 2, .valid = false }, .{ .id = 13, .children = 2, .valid = true },
    };
    for (cases) |case| {
        var builder = Builder.init(gpa);
        defer builder.deinit();
        const name = try builder.string("value");
        const empty = try builder.table(&.{});
        const child = try builder.table(&.{ .{ .ref = name }, .{ .u8 = 1 }, .{ .u8 = 6 }, .{ .ref = empty } });
        const children = try builder.referenceVector(([_]@TypeOf(child){ child, child })[0..case.children]);
        const field = try builder.table(&.{ .{ .ref = name }, .{ .u8 = 1 }, .{ .u8 = case.id }, .{ .ref = empty }, .none, .{ .ref = children } });
        const fields = try builder.referenceVector(&.{field});
        const schema = try builder.table(&.{ .none, .{ .ref = fields } });
        const message = try builder.table(&.{ .{ .i16 = metadata_version }, .{ .u8 = compat.enumToInt(HeaderKind.schema) }, .{ .ref = schema }, .{ .i64 = 0 } });
        const bytes = try builder.finish(message);
        defer gpa.free(bytes);
        const decoded = try readMessage(bytes);
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        const read = decodeFields(arena.allocator(), decoded.header);
        if (case.valid) {
            try std.testing.expectEqual(case.children, (try read)[0].children.len);
        } else try std.testing.expectError(error.InvalidSchema, read);
    }
}

test "[failure] - [format]: a schema field of a type zparq does not read is refused by name" {
    const gpa = std.testing.allocator;
    // Type ids of Schema.fbs: Null 1, Interval 11, Union 14, FixedSizeList 16,
    // Duration 18, RunEndEncoded 22, ListView 25, LargeListView 26.
    for ([_]u8{ 1, 11, 14, 16, 18, 22, 25, 26 }) |id| {
        var builder = Builder.init(gpa);
        defer builder.deinit();
        const name = try builder.string("value");
        const type_table = try builder.table(&.{});
        const field = try builder.table(&.{ .{ .ref = name }, .{ .u8 = 1 }, .{ .u8 = id }, .{ .ref = type_table } });
        const fields = try builder.referenceVector(&.{field});
        const schema = try builder.table(&.{ .none, .{ .ref = fields } });
        const message = try builder.table(&.{ .{ .i16 = metadata_version }, .{ .u8 = compat.enumToInt(HeaderKind.schema) }, .{ .ref = schema }, .{ .i64 = 0 } });
        const bytes = try builder.finish(message);
        defer gpa.free(bytes);
        const decoded = try readMessage(bytes);
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        try std.testing.expectError(error.UnsupportedType, decodeFields(arena.allocator(), decoded.header));
    }
}

test "[unit] - [flatbuffer]: a table with scalars, a string, and a vector reads back" {
    const gpa = std.testing.allocator;
    var builder = Builder.init(gpa);
    defer builder.deinit();
    const name = try builder.string("col");
    const first = try builder.table(&.{ .{ .i64 = 7 }, .{ .u8 = 3 } });
    const items = try builder.referenceVector(&.{first});
    const root = try builder.table(&.{ .{ .ref = name }, .none, .{ .i16 = -2 }, .{ .ref = items } });
    const bytes = try builder.finish(root);
    defer gpa.free(bytes);
    const table = try Table.root(bytes);
    try std.testing.expectEqualStrings("col", (try table.string(0)).?);
    try std.testing.expectEqual(@as(u8, 9), try table.scalar(u8, 1, 9));
    try std.testing.expectEqual(@as(i16, -2), try table.scalar(i16, 2, 0));
    const list = (try table.vector(3)).?;
    try std.testing.expectEqual(@as(usize, 1), list.count);
    const child = try list.table(0);
    try std.testing.expectEqual(@as(i64, 7), try child.scalar(i64, 0, 0));
    try std.testing.expectEqual(@as(u8, 3), try child.scalar(u8, 1, 0));
    try std.testing.expect((try child.vector(5)) == null);
}

test "[failure] - [flatbuffer]: a reference past the buffer is refused" {
    const gpa = std.testing.allocator;
    var builder = Builder.init(gpa);
    defer builder.deinit();
    const name = try builder.string("x");
    const root = try builder.table(&.{.{ .ref = name }});
    const bytes = try builder.finish(root);
    defer gpa.free(bytes);
    var damaged = try gpa.dupe(u8, bytes);
    defer gpa.free(damaged);
    std.mem.writeInt(u32, damaged[0..4], @intCast(damaged.len), .little);
    try std.testing.expectError(error.InvalidFlatbuffer, Table.root(damaged));
}
