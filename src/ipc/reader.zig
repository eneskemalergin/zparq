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

const std = @import("std");
const arrow = @import("../arrow.zig");
const bits = @import("../bits.zig");
const budget_mod = @import("../budget.zig");
const compression = @import("compression.zig");
const flatbuffer = @import("flatbuffer.zig");
const format = @import("format.zig");

pub const ReaderOptions = struct {
    /// The metadata bytes of one message, checked before they are read.
    max_message_metadata_bytes: usize = 64 * 1024 * 1024,
    /// The body bytes of one message, checked before they are read.
    max_message_body_bytes: usize = 256 * 1024 * 1024,
};

pub const Error = error{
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
    fn wrap(allocator: std.mem.Allocator, bytes: []align(8) u8) Error!*Body {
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
const Block = struct {
    allocator: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    bodies: std.ArrayList(*Body) = .empty,
    built: usize = 0,
    refs: usize = 0,

    fn create(allocator: std.mem.Allocator) Error!*Block {
        const block = try allocator.create(Block);
        block.* = .{ .allocator = allocator, .arena = .init(allocator) };
        return block;
    }

    /// Frees a block whose descriptors were never handed out.
    fn discard(block: *Block) void {
        block.releaseBodies();
        block.arena.deinit();
        block.allocator.destroy(block);
    }

    fn releaseBodies(block: *Block) void {
        for (block.bodies.items) |body| body.release();
        block.bodies.deinit(block.allocator);
    }

    /// Releases one descriptor's reference, and frees the block with the last one.
    fn release(block: *Block) void {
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
    message: format.Message,
    body: *Body,

    fn deinit(frame: *Frame) void {
        frame.body.release();
        frame.allocator.free(frame.metadata);
    }
};

/// The nodes, buffers, and variadic counts of one batch, copied out of its metadata.
const Batch = struct {
    length: usize,
    nodes: []const format.FieldNode,
    /// The spans name the body the batch reads from; a compressed body is decoded first.
    buffers: []format.BufferSpan,
    variadic: []const i64,
};

/// A dictionary's entries: its batch and body, kept until a batch of the same id replaces it.
const Dictionary = struct {
    id: i64,
    batch: Batch,
    body: *Body,
};

pub const StreamReader = struct {
    allocator: std.mem.Allocator,
    source: *std.Io.Reader,
    options: ReaderOptions,
    /// The schema's fields, with their names and zones copied in.
    arena: std.heap.ArenaAllocator,
    fields: []const format.Field,
    dictionaries: std.ArrayList(Dictionary) = .empty,
    /// The messages still to read, when the input is an IPC file whose footer
    /// counts them. Null reads to the end-of-stream marker.
    messages_left: ?usize = null,
    state: enum { open, finished, failed } = .open,

    /// Reads the schema message. `source` is borrowed until `deinit`.
    pub fn init(allocator: std.mem.Allocator, source: *std.Io.Reader, options: ReaderOptions) Error!StreamReader {
        return open(allocator, source, options, null);
    }

    /// Reads the schema message of a source that holds exactly `messages` messages.
    fn open(allocator: std.mem.Allocator, source: *std.Io.Reader, options: ReaderOptions, messages: ?usize) Error!StreamReader {
        var self: StreamReader = .{ .allocator = allocator, .source = source, .options = options, .arena = .init(allocator), .fields = &.{}, .messages_left = messages };
        errdefer self.deinit();
        var frame = (try self.readFrame()) orelse return error.InvalidStream;
        defer frame.deinit();
        if (frame.message.kind != .schema) return error.InvalidStream;
        // The parsed fields are charged to the message limit: a field costs more
        // in memory than the few bytes it takes in the message.
        var budget: budget_mod.Budget = .{ .used = 0, .limit = options.max_message_metadata_bytes };
        var charge: budget_mod.Allocator = .{ .backing = self.arena.allocator(), .budget = &budget };
        self.fields = format.decodeFields(charge.allocator(), frame.message.header) catch |err| {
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
    pub fn arrowSchema(self: *StreamReader) Error!arrow.Schema {
        if (self.state != .open) return error.InvalidState;
        const block = try Block.create(self.allocator);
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
    pub fn nextArray(self: *StreamReader) Error!?arrow.Array {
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
    fn readFrame(self: *StreamReader) Error!?Frame {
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
        const message = try format.readMessage(metadata);
        if (message.body_length > self.options.max_message_body_bytes) return error.BodyTooLarge;
        const body_length: usize = @intCast(message.body_length);
        if (body_length % 8 != 0) return error.InvalidStream;
        const body = try Body.wrap(self.allocator, try self.readBytes(body_length));
        return .{ .allocator = self.allocator, .metadata = metadata, .message = message, .body = body };
    }

    /// Reads `length` bytes into a new allocation. The allocation grows as the
    /// input arrives, so a damaged length reserves no more than the input has
    /// delivered (twice over, at most).
    fn readBytes(self: *StreamReader, length: usize) Error![]align(8) u8 {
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

    fn takeU32(self: *StreamReader) Error!u32 {
        return self.source.takeInt(u32, .little) catch |err| mapReadError(err);
    }

    /// The input after a file's counted messages: an optional end-of-stream
    /// marker, then the end of the input.
    fn finishFileMessages(self: *StreamReader) Error!?Frame {
        if (!try self.hasInput()) return null;
        if (try self.takeU32() != continuation) return error.InvalidStream;
        if (try self.takeU32() != 0) return error.InvalidStream;
        if (try self.hasInput()) return error.InvalidStream;
        return null;
    }

    /// Whether the input has another byte. A read failure is an error; the end is not.
    fn hasInput(self: *StreamReader) Error!bool {
        _ = self.source.peekByte() catch |err| switch (err) {
            error.EndOfStream => return false,
            error.ReadFailed => return error.ReadFailed,
        };
        return true;
    }

    /// The body a batch reads from: the frame's own body, or a new body with every
    /// buffer decoded when the batch is compressed. The spans are rewritten to
    /// the decoded body. The caller owns one reference.
    fn batchBody(self: *StreamReader, frame: *Frame, view: format.BatchView, batch: Batch) Error!*Body {
        const codec = view.codec orelse return frame.body.retain();
        const bytes = try compression.decodeBody(self.allocator, codec, frame.body.bytes, batch.buffers, self.options.max_message_body_bytes);
        return Body.wrap(self.allocator, bytes);
    }

    fn storeDictionary(self: *StreamReader, frame: *Frame) Error!void {
        const view = try format.DictionaryView.decode(frame.message.header);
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

    fn buildRecord(self: *StreamReader, frame: *Frame) Error!arrow.Array {
        const view = try format.BatchView.decode(frame.message.header);
        const length = std.math.cast(usize, view.length) orelse return error.Overflow;
        const batch = try copyBatch(self.allocator, view);
        defer freeBatch(self.allocator, batch);
        const block = try Block.create(self.allocator);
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
    block: *Block,
    body: []const u8,
    batch: Batch,
    next_node: usize = 0,
    next_buffer: usize = 0,
    next_variadic: usize = 0,
    /// The dictionaries a dictionary field may refer to.
    dictionaries: []const Dictionary,

    fn describe(ctx: *Context, field: *const format.Field, expected: ?usize, depth: usize) Error!*arrow.Array {
        if (depth > format.max_depth) return error.UnsupportedType;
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
                buffers[1] = try ctx.fixed(length, try format.fixedWidth(field.type));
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
                try checkViews(view_bytes[0 .. length * arrow.view_bytes], sizes);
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
    fn describeDictionary(ctx: *Context, field: *const format.Field, dictionary: format.Dictionary, length: usize, nulls: usize) Error!*arrow.Array {
        const entry = findDictionary(ctx.dictionaries, dictionary.id) orelse return error.InvalidStream;
        const width = try format.fixedWidth(dictionary.index);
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

    fn takeNode(ctx: *Context) Error!format.FieldNode {
        if (ctx.next_node >= ctx.batch.nodes.len) return error.InvalidStream;
        ctx.next_node += 1;
        const node = ctx.batch.nodes[ctx.next_node - 1];
        if (node.length < 0 or node.null_count < 0) return error.InvalidArray;
        return node;
    }

    /// The next buffer's bytes, which lie inside the body.
    fn takeBytes(ctx: *Context) Error![]const u8 {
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
    fn takeVariadic(ctx: *Context) Error!usize {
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
    fn validity(ctx: *Context, length: usize, nulls: usize) Error!?*const anyopaque {
        const bytes = try ctx.takeBytes();
        if (bytes.len == 0) {
            if (nulls != 0) return error.InvalidArray;
            return null;
        }
        if (bytes.len < (length + 7) / 8) return error.InvalidArray;
        if (length - bits.count(bytes, 0, length) != nulls) return error.InvalidArray;
        return bytes.ptr;
    }

    fn bitmap(ctx: *Context, length: usize) Error!?*const anyopaque {
        const bytes = try ctx.takeBytes();
        if (bytes.len < (length + 7) / 8) return error.InvalidArray;
        if (length == 0) return null;
        return bytes.ptr;
    }

    fn fixed(ctx: *Context, length: usize, width: usize) Error!?*const anyopaque {
        const bytes = try ctx.takeBytes();
        const need = std.math.mul(usize, length, width) catch return error.Overflow;
        if (bytes.len < need) return error.InvalidArray;
        if (length == 0) return null;
        return bytes.ptr;
    }

    /// The offsets of `length` values, which must start at a non-negative value,
    /// never decrease, and end at `end`. An absent buffer is valid only for no values.
    fn offsets(ctx: *Context, length: usize, wide: bool) Error!Offsets {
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
    fn views(ctx: *Context, length: usize) Error!*const anyopaque {
        const bytes = try ctx.takeBytes();
        const need = std.math.mul(usize, length, arrow.view_bytes) catch return error.Overflow;
        if (bytes.len < need) return error.InvalidArray;
        if (length == 0) return &zero_offsets;
        return bytes.ptr;
    }

    fn finish(ctx: *Context) Error!void {
        if (ctx.next_node != ctx.batch.nodes.len or ctx.next_buffer != ctx.batch.buffers.len or ctx.next_variadic != ctx.batch.variadic.len) return error.InvalidStream;
    }

    /// Creates the descriptor of one array. Its children and dictionary are
    /// descriptors of the same block, and each counts one reference.
    fn newArray(ctx: *Context, buffers_in: []const ?*const anyopaque, children: []*arrow.Array, length: usize, nulls: usize) Error!*arrow.Array {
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

fn findDictionary(dictionaries: []const Dictionary, id: i64) ?Dictionary {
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
fn checkViews(views: []const u8, sizes: []const i64) Error!void {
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

fn copyBatch(allocator: std.mem.Allocator, view: format.BatchView) Error!Batch {
    const length = std.math.cast(usize, view.length) orelse return error.Overflow;
    try view.nodes.requireExtent(16);
    try view.buffers.requireExtent(16);
    if (view.variadic) |vector| try vector.requireExtent(8);
    const nodes = try allocator.alloc(format.FieldNode, view.nodes.count);
    errdefer allocator.free(nodes);
    for (nodes, 0..) |*node, i| node.* = try view.node(i);
    const buffers = try allocator.alloc(format.BufferSpan, view.buffers.count);
    errdefer allocator.free(buffers);
    for (buffers, 0..) |*span, i| span.* = try view.buffer(i);
    const variadic_count: usize = if (view.variadic) |vector| vector.count else 0;
    const variadic = try allocator.alloc(i64, variadic_count);
    errdefer allocator.free(variadic);
    for (variadic, 0..) |*count, i| count.* = try view.variadicCount(i);
    return .{ .length = length, .nodes = nodes, .buffers = buffers, .variadic = variadic };
}

fn freeBatch(allocator: std.mem.Allocator, batch: Batch) void {
    allocator.free(batch.nodes);
    allocator.free(batch.buffers);
    allocator.free(batch.variadic);
}

fn mapReadError(err: anytype) Error {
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
    pub fn openBuffer(allocator: std.mem.Allocator, bytes: []const u8, options: ReaderOptions) Error!FileReader {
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
    pub fn arrowSchema(self: *FileReader) Error!arrow.Schema {
        return self.stream.arrowSchema();
    }

    /// The next record batch as a struct array, owned by the caller; null after the last.
    pub fn nextArray(self: *FileReader) Error!?arrow.Array {
        return self.stream.nextArray();
    }
};

const Region = struct { body: []const u8, messages: usize };

/// The messages of a file, between its leading magic and its footer, and how many
/// there are. The magic is checked at both ends, and the footer must fit between them.
fn fileRegion(bytes: []const u8) Error!Region {
    const magic = "ARROW1";
    const trailer = 10;
    if (bytes.len < 8 + trailer) return error.InvalidStream;
    if (!std.mem.eql(u8, bytes[0..magic.len], magic)) return error.InvalidStream;
    if (!std.mem.eql(u8, bytes[bytes.len - magic.len ..], magic)) return error.InvalidStream;
    const footer_length: usize = std.mem.readInt(u32, bytes[bytes.len - trailer ..][0..4], .little);
    if (footer_length > bytes.len - 8 - trailer) return error.InvalidStream;
    const footer_start = bytes.len - trailer - footer_length;
    const footer = try format.FooterView.decode(bytes[footer_start .. bytes.len - trailer]);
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
    const block: *Block = @ptrCast(@alignCast(array.private_data.?));
    arrow.releaseChildren(array);
    array.release = null;
    array.private_data = null;
    block.release();
}

fn releaseSchema(schema: *arrow.Schema) callconv(.c) void {
    const block: *Block = @ptrCast(@alignCast(schema.private_data.?));
    arrow.releaseChildren(schema);
    schema.release = null;
    schema.private_data = null;
    block.release();
}

// --- Schema descriptors ---

/// The C Data schema of a field, in `block`. A dictionary field's format is its
/// index type, and its value type is the dictionary schema.
fn schemaOf(block: *Block, field: *const format.Field, depth: usize) Error!*arrow.Schema {
    if (depth > format.max_depth) return error.UnsupportedType;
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
            .format = (try format.formatOf(arena, field.type)).ptr,
            .name = "",
            .n_children = @intCast(value_children.len),
            .children = if (value_children.len == 0) null else value_children.ptr,
            .release = releaseSchema,
            .private_data = block,
        };
        node.* = .{
            .format = (try format.formatOf(arena, dictionary.index)).ptr,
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
        .format = (try format.formatOf(arena, field.type)).ptr,
        .name = name.ptr,
        .flags = flags,
        .n_children = @intCast(children.len),
        .children = if (children.len == 0) null else children.ptr,
        .release = releaseSchema,
        .private_data = block,
    };
    return node;
}

fn schemasOf(block: *Block, fields: []const format.Field, depth: usize) Error![]*arrow.Schema {
    const children = try block.arena.allocator().alloc(*arrow.Schema, fields.len);
    for (fields, children) |*field, *slot| slot.* = try schemaOf(block, field, depth + 1);
    return children;
}

/// A dictionary batch message for dictionary 0 with `isDelta` set: no rows,
/// and empty node and buffer lists.
const DeltaDictionaryHeader = struct {
    pub fn write(_: DeltaDictionaryHeader, builder: *flatbuffer.Builder) flatbuffer.BuildError!usize {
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
    const fields = [_]format.Field{.{ .name = "s", .nullable = true, .type = .utf8, .dictionary = .{ .id = 0, .index = .{ .int = .{ .bits = 32, .signed = true } }, .ordered = false } }};
    const schema = try format.schemaMessage(gpa, &fields);
    defer gpa.free(schema);
    const delta = try format.writeMessage(gpa, .dictionary_batch, 0, DeltaDictionaryHeader{});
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
