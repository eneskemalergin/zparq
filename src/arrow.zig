//! Arrow C Data exchange with independent array and schema releases, and the
//! Arrow C stream of record batches.
//!
//! Export moves ColumnChunk storage without copying payloads. Import copies borrowed
//! foreign buffers; callers must supply valid readable pointers and extents.
//! Allocators used by exports must outlive the foreign consumer's release.

const std = @import("std");
const builtin = @import("builtin");
const batch_mod = @import("batch.zig");
const bits = @import("bits.zig");
const level_bits = @import("levels.zig");
const metadata = @import("metadata.zig");
const plain = @import("encoding/plain.zig");
const record_batch = @import("record_batch.zig");
const utf8 = @import("utf8.zig");

pub const Array = extern struct {
    length: i64 = 0,
    null_count: i64 = 0,
    offset: i64 = 0,
    n_buffers: i64 = 0,
    n_children: i64 = 0,
    buffers: ?[*]const ?*const anyopaque = null,
    children: ?[*]*Array = null,
    dictionary: ?*Array = null,
    release: ?*const fn (*Array) callconv(.c) void = null,
    private_data: ?*anyopaque = null,
};

pub const Schema = extern struct {
    format: ?[*:0]const u8 = null,
    name: ?[*:0]const u8 = null,
    metadata: ?[*]const u8 = null,
    flags: i64 = 0,
    n_children: i64 = 0,
    children: ?[*]*Schema = null,
    dictionary: ?*Schema = null,
    release: ?*const fn (*Schema) callconv(.c) void = null,
    private_data: ?*anyopaque = null,
};

pub const Stream = extern struct {
    get_schema: ?*const fn (*Stream, *Schema) callconv(.c) c_int = null,
    get_next: ?*const fn (*Stream, *Array) callconv(.c) c_int = null,
    get_last_error: ?*const fn (*Stream) callconv(.c) ?[*:0]const u8 = null,
    release: ?*const fn (*Stream) callconv(.c) void = null,
    private_data: ?*anyopaque = null,
};

const RecordStreamOwner = struct {
    allocator: std.mem.Allocator,
    records: record_batch.RecordBatchReader,
    last_error: ?[*:0]const u8 = null,
};

/// Exports the batches of `records` as an Arrow C stream of owned struct
/// arrays, one child per selected top-level field, with the struct schema.
/// The stream takes `records`; on error the caller keeps it. Each array
/// releases independently of the stream and the reader, and stays valid after
/// both are destroyed. The end of the stream is an array with a null `release`.
/// The allocator given to `records.init` must outlive every returned array and
/// schema. Calls on one stream must be serialized.
pub fn exportRecordStream(records: record_batch.RecordBatchReader) error{OutOfMemory}!Stream {
    const owner = try records.allocator.create(RecordStreamOwner);
    owner.* = .{ .allocator = records.allocator, .records = records };
    return .{ .get_schema = recordSchema, .get_next = recordNext, .get_last_error = recordError, .release = releaseRecordStream, .private_data = owner };
}

fn recordOwner(stream: *Stream) *RecordStreamOwner {
    return @ptrCast(@alignCast(stream.private_data.?));
}

/// C Stream status for an error: 5 (EIO) or 12 (ENOMEM).
pub fn streamStatus(err: anyerror) c_int {
    return if (err == error.OutOfMemory) 12 else 5;
}

/// The error of a failed C Stream call: 12 (ENOMEM) is an allocation failure,
/// and any other status is the producer's failure.
pub fn streamFailure(status: c_int) error{ OutOfMemory, StreamFailed } {
    return if (status == 12) error.OutOfMemory else error.StreamFailed;
}

fn recordSchema(stream: *Stream, schema: *Schema) callconv(.c) c_int {
    schema.* = .{};
    const owner = recordOwner(stream);
    schema.* = owner.records.arrowSchema() catch |err| {
        owner.last_error = @errorName(err).ptr;
        return streamStatus(err);
    };
    owner.last_error = null;
    return 0;
}

fn recordNext(stream: *Stream, array: *Array) callconv(.c) c_int {
    array.* = .{};
    const owner = recordOwner(stream);
    const next = owner.records.nextArray() catch |err| {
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

fn recordError(stream: *Stream) callconv(.c) ?[*:0]const u8 {
    return recordOwner(stream).last_error;
}

fn releaseRecordStream(stream: *Stream) callconv(.c) void {
    const owner = recordOwner(stream);
    const allocator = owner.allocator;
    owner.records.deinit();
    allocator.destroy(owner);
    stream.release = null;
    stream.private_data = null;
}

pub const Export = struct {
    array: Array,
    schema: Schema,

    pub fn deinit(value: *Export) void {
        if (value.array.release) |release| release(&value.array);
        if (value.schema.release) |release| release(&value.schema);
    }
};

pub const Error = error{ UnsupportedType, UnsupportedNesting, UnsupportedFormat, DenseLayout, InvalidArray, InvalidSchema, DecimalOutOfRange, OutOfMemory, OffsetOverflow };

const ArrayOwner = struct {
    allocator: std.mem.Allocator,
    batch: batch_mod.ColumnChunk,
    buffers: [3]?*const anyopaque,
};

const SchemaOwner = struct {
    allocator: std.mem.Allocator,
    name: [:0]u8,
    format: [:0]u8,
};

/// Moves a flat spaced batch into Arrow descriptors. On success batch becomes
/// empty; on failure it is unchanged. Release each descriptor exactly once.
/// Byte arrays export as binary, preserving bytes without claiming UTF-8.
/// allocator must be the allocator that owns batch's buffers.
pub fn exportBatch(allocator: std.mem.Allocator, batch: *batch_mod.ColumnChunk, name: []const u8) Error!Export {
    if (std.mem.indexOfScalar(u8, name, 0) != null) return error.InvalidArray;
    if (batch.physical_type == .fixed_len_byte_array and batch.type_length == 0) return error.InvalidArray;
    if (batch.layout != .spaced) return error.DenseLayout;
    if (batch.max_repetition_level != 0 or batch.max_definition_level > 1) return error.UnsupportedNesting;
    var format_buffer: [32]u8 = undefined;
    const format: []const u8 = switch (batch.physical_type) {
        .boolean => "b",
        .int32 => "i",
        .int64 => "l",
        .float => "f",
        .double => "g",
        .byte_array => "z",
        .fixed_len_byte_array => std.fmt.bufPrint(&format_buffer, "w:{d}", .{batch.type_length}) catch unreachable,
        else => return error.UnsupportedType,
    };
    if (batch.value_count > std.math.maxInt(i64)) return error.OffsetOverflow;
    if (batch.physical_type == .byte_array and batch.bytes.items.len > std.math.maxInt(i32)) return error.OffsetOverflow;
    // Values a batch borrows from a page are copied in, so the array owns every buffer it names.
    if (batch.borrowed_values) |borrowed| {
        try batch.value_bytes.appendSlice(allocator, borrowed);
        batch.borrowed_values = null;
    }
    const schema_owner = try allocator.create(SchemaOwner);
    errdefer allocator.destroy(schema_owner);
    const owned_name = try allocator.dupeSentinel(u8, name, 0);
    errdefer allocator.free(owned_name);
    const owned_format = try allocator.dupeSentinel(u8, format, 0);
    errdefer allocator.free(owned_format);
    const owner = try allocator.create(ArrayOwner);
    owner.* = .{ .allocator = allocator, .batch = batch.*, .buffers = .{ null, null, null } };
    owner.buffers[0] = if (batch.validity()) |validity| validity.ptr else null;
    const variable = batch.physical_type == .byte_array;
    owner.buffers[1] = if (variable) @ptrCast(batch.offsets.items.ptr) else batch.value_bytes.items.ptr;
    if (variable) owner.buffers[2] = batch.bytes.items.ptr;
    schema_owner.* = .{ .allocator = allocator, .name = owned_name, .format = owned_format };
    const result: Export = .{
        .array = .{
            .length = @intCast(batch.value_count),
            .null_count = @intCast(batch.null_slots),
            .n_buffers = if (variable) 3 else 2,
            .buffers = &owner.buffers,
            .release = releaseArray,
            .private_data = owner,
        },
        .schema = .{ .format = owned_format.ptr, .name = owned_name.ptr, .flags = 2, .release = releaseSchema, .private_data = schema_owner },
    };
    batch.* = .{};
    return result;
}

fn releaseArray(array: *Array) callconv(.c) void {
    const owner: *ArrayOwner = @ptrCast(@alignCast(array.private_data.?));
    const allocator = owner.allocator;
    owner.batch.deinit(allocator);
    allocator.destroy(owner);
    array.release = null;
    array.private_data = null;
}

fn releaseSchema(schema: *Schema) callconv(.c) void {
    const owner: *SchemaOwner = @ptrCast(@alignCast(schema.private_data.?));
    const allocator = owner.allocator;
    allocator.free(owner.name);
    allocator.free(owner.format);
    allocator.destroy(owner);
    schema.release = null;
    schema.private_data = null;
}

/// Copies a primitive foreign array without taking its release responsibility.
/// Buffer pointers must remain readable and unchanged until this call returns.
/// Unaligned numeric and offset buffers are accepted and copied bytewise.
pub fn importArray(allocator: std.mem.Allocator, array: *const Array, schema: *const Schema) Error!batch_mod.ColumnChunk {
    if (array.release == null or schema.release == null or array.length < 0 or array.offset < 0 or array.null_count < -1 or array.null_count > array.length) return error.InvalidArray;
    if (array.n_children != 0 or schema.n_children != 0 or array.dictionary != null or schema.dictionary != null) return error.UnsupportedNesting;
    const format = std.mem.span(schema.format orelse return error.InvalidArray);
    var width: usize = 0;
    const physical: metadata.PhysicalType = if (std.mem.eql(u8, format, "b")) .boolean else if (std.mem.eql(u8, format, "i") or std.mem.eql(u8, format, "I")) blk: {
        width = 4;
        break :blk .int32;
    } else if (std.mem.eql(u8, format, "l") or std.mem.eql(u8, format, "L")) blk: {
        width = 8;
        break :blk .int64;
    } else if (std.mem.eql(u8, format, "f")) blk: {
        width = 4;
        break :blk .float;
    } else if (std.mem.eql(u8, format, "g")) blk: {
        width = 8;
        break :blk .double;
    } else if (std.mem.eql(u8, format, "z") or std.mem.eql(u8, format, "u") or std.mem.eql(u8, format, "Z") or std.mem.eql(u8, format, "U") or std.mem.eql(u8, format, "vz") or std.mem.eql(u8, format, "vu")) .byte_array else if (std.mem.startsWith(u8, format, "w:")) blk: {
        width = std.fmt.parseInt(u32, format[2..], 10) catch return error.UnsupportedType;
        if (width == 0) return error.UnsupportedType;
        break :blk .fixed_len_byte_array;
    } else return error.UnsupportedType;
    const count = std.math.cast(usize, array.length) orelse return error.OffsetOverflow;
    const offset = std.math.cast(usize, array.offset) orelse return error.OffsetOverflow;
    const end = std.math.add(usize, offset, count) catch return error.OffsetOverflow;
    if (end > std.math.maxInt(usize) - 8) return error.OffsetOverflow;
    const variable = physical == .byte_array;
    const view = std.mem.startsWith(u8, format, "v");
    if (view) {
        if (array.n_buffers < 3) return error.InvalidArray;
    } else if (array.n_buffers != (if (variable) @as(i64, 3) else 2)) return error.InvalidArray;
    const buffers = array.buffers orelse return error.InvalidArray;
    var batch: batch_mod.ColumnChunk = .{
        .physical_type = physical,
        .type_length = if (physical == .fixed_len_byte_array) @intCast(width) else 0,
        .len = count,
        .value_count = count,
        .row_count = count,
        .max_definition_level = 1,
    };
    errdefer batch.deinit(allocator);
    if (buffers[0]) |validity| {
        const bytes: [*]const u8 = @ptrCast(validity);
        try batch.validity_bits.resize(allocator, (count + 7) / 8);
        bits.fillBytes(batch.validity_bits.items, 0);
        bits.copy(batch.validity_bits.items, 0, bytes[0 .. (end + 7) / 8], offset, count);
        batch.null_slots = count - bits.count(batch.validity_bits.items, 0, count);
    } else if (array.null_count > 0) return error.InvalidArray;
    batch.null_entries = batch.null_slots;
    if (array.null_count >= 0 and batch.null_entries != array.null_count) return error.InvalidArray;
    if (view) {
        // Null slots hold no value, whatever their view says, so they are empty.
        try batch.offsets.resize(allocator, count + 1);
        batch.offsets.items[0] = 0;
        for (0..count) |i| {
            const value: []const u8 = if (validAt(array, offset + i)) try viewBytes(array, offset + i) else &.{};
            try appendViewValue(allocator, &batch.bytes, value);
            batch.offsets.items[i + 1] = @intCast(batch.bytes.items.len);
        }
    } else if (variable) {
        const wide = std.mem.eql(u8, format, "U") or std.mem.eql(u8, format, "Z");
        const step: usize = if (wide) 8 else 4;
        if (end > (std.math.maxInt(usize) / step) - 1) return error.OffsetOverflow;
        const raw: [*]const u8 = @ptrCast(buffers[1] orelse return error.InvalidArray);
        const start = offsetEntry(raw, offset, wide);
        if (start < 0) return error.InvalidArray;
        try batch.offsets.resize(allocator, count + 1);
        var previous = start;
        for (batch.offsets.items, 0..) |*item, i| {
            const value = offsetEntry(raw, offset + i, wide);
            if (value < previous) return error.InvalidArray;
            // The batch holds 32-bit offsets, so a 64-bit array past 4 GiB of bytes is refused.
            item.* = std.math.cast(u32, value - start) orelse return error.OffsetOverflow;
            previous = value;
        }
        const length: usize = @intCast(previous - start);
        if (length > 0) {
            const bytes: [*]const u8 = @ptrCast(buffers[2] orelse return error.InvalidArray);
            try batch.bytes.appendSlice(allocator, bytes[@intCast(start)..][0..length]);
        }
    } else if (physical == .boolean) {
        try batch.value_bytes.resize(allocator, (count + 7) / 8);
        bits.fillBytes(batch.value_bytes.items, 0);
        if (count > 0) {
            const raw: [*]const u8 = @ptrCast(buffers[1] orelse return error.InvalidArray);
            bits.copy(batch.value_bytes.items, 0, raw[0 .. (end + 7) / 8], offset, count);
            if (batch.null_slots != 0) for (batch.value_bytes.items, batch.validity_bits.items) |*byte, valid| {
                byte.* &= valid;
            };
        }
    } else {
        const total = std.math.mul(usize, end, width) catch return error.OffsetOverflow;
        if (count > 0) {
            const raw: [*]const u8 = @ptrCast(buffers[1] orelse return error.InvalidArray);
            try batch.value_bytes.appendSlice(allocator, raw[offset * width .. total]);
            if (batch.null_slots != 0) for (0..count) |i| {
                if (batch.isNull(i)) @memset(batch.value_bytes.items[i * width ..][0..width], 0);
            };
        }
    }
    return batch;
}

/// Reads entry `index` of a binary offsets buffer of 32-bit or 64-bit entries.
fn offsetEntry(raw: [*]const u8, index: usize, wide: bool) i64 {
    if (wide) return std.mem.readInt(i64, raw[index * 8 ..][0..8], .little);
    return std.mem.readInt(i32, raw[index * 4 ..][0..4], .little);
}

/// Appends one view value to a byte-array batch, whose offsets are 32-bit. The
/// total is checked before any byte is copied.
fn appendViewValue(allocator: std.mem.Allocator, bytes: *std.ArrayList(u8), value: []const u8) Error!void {
    if (value.len > std.math.maxInt(u32) - bytes.items.len) return error.OffsetOverflow;
    try bytes.appendSlice(allocator, value);
}

test "[failure] - [arrow views]: a value past the 32-bit offset range is refused before it is copied" {
    // Only address space is reserved: `rawAlloc` and `rawFree` skip the fill that
    // `alloc` and `free` write over the whole slice in the safe modes, and no
    // byte is written when the value is refused.
    const len = (@as(usize, 1) << 32) + 16;
    const page = std.heap.page_allocator;
    const reserved = (page.rawAlloc(len, .fromByteUnits(1), @returnAddress()) orelse return error.OutOfMemory)[0..len];
    defer page.rawFree(reserved, .fromByteUnits(1), @returnAddress());
    const stored = std.math.maxInt(u32) - 3;
    var bytes: std.ArrayList(u8) = .initBuffer(reserved);
    bytes.items.len = stored;
    try std.testing.expectError(error.OffsetOverflow, appendViewValue(std.testing.allocator, &bytes, "abcdef"));
    try std.testing.expectEqual(@as(usize, stored), bytes.items.len);
}

/// Bytes of one view of a binary or utf-8 view array, and the longest value a
/// view stores inline.
pub const view_bytes = 16;
pub const view_inline_max = 12;

/// Writes the views of the values that `offsets` delimit in `data`, the one
/// data buffer of the array, which is buffer 0. A value of at most 12 bytes is
/// stored inline after its length. A longer one keeps its first four bytes, then
/// buffer index 0 and its offset in `data`. `offsets` starts at 0, does not
/// decrease, and ends within `data`; `views` holds `offsets.len - 1` views.
/// Null slots are zero-length values, which are written inline.
pub fn fillViews(views: []u8, offsets: []const i32, data: []const u8) void {
    std.debug.assert(offsets.len >= 1 and views.len == (offsets.len - 1) * view_bytes);
    for (0..offsets.len - 1) |i| {
        const start: usize = @intCast(offsets[i]);
        const end: usize = @intCast(offsets[i + 1]);
        const len = end - start;
        const view = views[i * view_bytes ..][0..view_bytes];
        std.mem.writeInt(i32, view[0..4], @intCast(len), .little);
        if (len <= view_inline_max) {
            @memset(view[4..], 0);
            @memcpy(view[4..][0..len], data[start..end]);
        } else {
            @memcpy(view[4..8], data[start..][0..4]);
            std.mem.writeInt(i32, view[8..12], 0, .little);
            std.mem.writeInt(i32, view[12..16], offsets[i], .little);
        }
    }
}

// --- Arrow struct shredding ---

/// The Parquet shape of an Arrow struct schema, and the shredder that turns
/// struct rows into the leaf batches that `writer.Writer.appendLeaf` takes.
///
/// Top-level fields are the children of the schema's root struct. Leaves are
/// numbered in depth-first order, as the Parquet schema numbers them. Structs
/// become Parquet groups, lists (`+l`, `+L`) three-level lists, and maps
/// (`+m`) MAP groups with a non-null key. Accepted leaves: booleans; integers
/// of 8 to 64 bits; float16, float, and double; dates, times, and timestamps,
/// with or without a zone (a zone makes the timestamp UTC-adjusted); decimal128;
/// fixed-size binary; UTF-8 and binary with 32-bit or 64-bit offsets, and UTF-8
/// and binary views. Other formats, including dictionary and null arrays, fail
/// with `UnsupportedFormat`.
pub const Records = struct {
    arena: std.heap.ArenaAllocator,
    root: *Node,
    /// The Parquet schema in depth-first order, for `writer.Writer.initSchema`.
    nodes: []metadata.SchemaNode,
    /// The leaf columns of `nodes`, as `metadata.buildColumns` computes them.
    columns: []metadata.Column,
    /// The primitive node of each leaf.
    leaf_nodes: []*Node,
    /// Every top-level field is a primitive, so leaf `i` is field `i`, and rows
    /// can be taken a range at a time (`flatRows`).
    flat: bool = false,
    /// Logical bytes that every row adds, whatever its values: the level and
    /// validity bytes, the width of fixed-size values, and the four-byte length
    /// of each byte-array slot. A byte array adds its bytes on top, see `flatFit`.
    flat_row_cost: usize = 0,
    flat_has_bytes: bool = false,
    /// Leaf `i` has levels of its own: its entries go to a `batch.LeafEntries` (see
    /// `appendNested`), and those of a flat leaf to a `ColumnChunk`.
    nested: []const bool,

    /// Derives the Parquet shape of `schema`, a struct whose children are the
    /// top-level fields. The schema is only read; its names are copied.
    pub fn init(allocator: std.mem.Allocator, schema: *const Schema) Error!Records {
        var arena = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();
        const gpa = arena.allocator();
        var builder: Builder = .{ .arena = gpa };
        if (!std.mem.eql(u8, try formatOf(schema), "+s")) return error.InvalidSchema;
        const root = try gpa.create(Node);
        root.* = .{ .name = "schema", .kind = .structure, .nullable = false };
        root.children = try builder.children(schema, 0);
        root.leaf_end = builder.leaves.items.len;
        var nodes: std.ArrayList(metadata.SchemaNode) = .empty;
        try nodes.append(gpa, .{ .name = "schema", .num_children = @intCast(root.children.len) });
        for (root.children) |child| try exportNode(gpa, &nodes, child, repetitionOf(child));
        const schema_nodes = try nodes.toOwnedSlice(gpa);
        const columns = metadata.buildColumns(gpa, schema_nodes, .{}) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else error.InvalidSchema;
        if (columns.len != builder.leaves.items.len) return error.InvalidSchema;
        var flat = true;
        for (root.children) |child| flat = flat and child.kind == .primitive;
        var row_cost: usize = 0;
        var has_bytes = false;
        if (flat) for (builder.leaves.items, columns) |node, column| {
            if (column.max_definition_level > 0) row_cost += 3;
            switch (node.store) {
                .var32, .var64, .view => {
                    row_cost += 4;
                    has_bytes = true;
                },
                else => row_cost += node.width,
            }
        };
        const nested = try gpa.alloc(bool, columns.len);
        for (nested, columns) |*value, column| value.* = column.max_definition_level > 1 or column.max_repetition_level > 0;
        return .{ .arena = arena, .root = root, .nodes = schema_nodes, .columns = columns, .leaf_nodes = try builder.leaves.toOwnedSlice(gpa), .flat = flat, .flat_row_cost = row_cost, .flat_has_bytes = has_bytes, .nested = nested };
    }

    pub fn deinit(records: *Records) void {
        records.arena.deinit();
        records.* = undefined;
    }

    /// Shreds row `row` of the struct array `array` into the leaf buffers, one
    /// root record: the entries of leaf `i` go to `entries[i]` when
    /// `nested[i]`, and to `leaves[i]` otherwise. Returns the logical bytes the
    /// record adds, by the cost rule of `writer.BufferedWriter`: level bytes,
    /// value bytes, and one validity byte per nullable slot, whichever buffer
    /// holds them. A failed record may leave partial entries.
    pub fn shredRow(records: *const Records, allocator: std.mem.Allocator, leaves: []batch_mod.ColumnChunk, entries: []batch_mod.LeafEntries, array: *const Array, row: usize) Error!usize {
        var context: Shred = .{ .allocator = allocator, .records = records, .leaves = leaves, .entries = entries };
        try shredNode(&context, records.root, array, row, 0, 0);
        return context.cost;
    }
};

/// Rows that fit a group, and the logical bytes they add.
pub const FlatFit = struct { count: usize = 0, cost: usize = 0 };

/// Rows that `flatFit` prices together before it looks at them one by one.
const fit_chunk_rows: usize = 1024;

/// Whether `other` has the same Parquet schema, names included.
pub fn sameShape(records: *const Records, other: *const Records) bool {
    if (records.nodes.len != other.nodes.len) return false;
    for (records.nodes, other.nodes) |a, b| {
        if (!std.mem.eql(u8, a.name, b.name) or a.physical_type != b.physical_type or a.type_length != b.type_length or a.repetition != b.repetition or a.num_children != b.num_children) return false;
        if (!std.meta.eql(a.logical_type, b.logical_type)) return false;
    }
    return true;
}

/// Checks the top-level shape of a struct array of this schema.
pub fn checkArray(records: *const Records, array: *const Array) Error!void {
    _ = try offsetOf(array);
    if (array.length < 0 or !childrenMatch(array, records.root.children.len)) return error.InvalidArray;
    if (array.n_children != 0 and array.children == null) return error.InvalidArray;
    for (0..records.root.children.len) |i| {
        const child = array.children.?[i];
        const stop = std.math.add(i64, array.offset, array.length) catch return error.InvalidArray;
        if (child.length < stop) return error.InvalidArray;
    }
}

/// Whether the rows of this checked struct array are those of its fields, for `flatRows`:
/// flat records, and no validity buffer on the struct itself.
pub fn isFlat(records: *const Records, array: *const Array) bool {
    return records.flat and validityBitmap(array) == null;
}

/// How many rows from `row` of a flat struct array fit a group with `room`
/// logical bytes, at most `max_rows` of them, and their cost. The checks on
/// values, such as nulls in required fields, are left to `flatRows`. The
/// search costs no more than the rows it accepts plus one chunk.
pub fn flatFit(records: *const Records, array: *const Array, row: usize, available: usize, max_rows: usize, room: usize) Error!FlatFit {
    const limit = @min(available, max_rows);
    if (!records.flat_has_bytes) {
        const count = if (records.flat_row_cost == 0) limit else @min(limit, room / records.flat_row_cost);
        return .{ .count = count, .cost = count * records.flat_row_cost };
    }
    var fit: FlatFit = .{};
    while (fit.count < limit) {
        // Usually a whole chunk fits, and its cost is a sum over the offsets.
        const chunk = @min(limit - fit.count, fit_chunk_rows);
        const chunk_cost = try rangeCost(records, array, row + fit.count, chunk);
        if (chunk_cost <= room - fit.cost) {
            fit = .{ .count = fit.count + chunk, .cost = fit.cost + chunk_cost };
            continue;
        }
        // The first row that does not fit is in this chunk: take rows one at a time.
        while (fit.count < limit) {
            const cost = try rangeCost(records, array, row + fit.count, 1);
            if (cost > room - fit.cost) break;
            fit = .{ .count = fit.count + 1, .cost = fit.cost + cost };
        }
        break;
    }
    return fit;
}

/// The logical bytes of `count` rows from physical row `row` of a flat struct
/// array, by the cost rule of `shredRow`.
fn rangeCost(records: *const Records, array: *const Array, row: usize, count: usize) Error!usize {
    var cost = try checkedMul(count, records.flat_row_cost);
    const root_index = try checkedAdd(try offsetOf(array), row);
    for (records.leaf_nodes, 0..) |node, leaf| {
        if (node.store == .view) {
            const child = (array.children orelse return error.InvalidArray)[leaf];
            const first = try checkedAdd(try offsetOf(child), root_index);
            for (0..count) |k| {
                if (validAt(child, first + k)) cost += try viewLength(child, first + k);
            }
            continue;
        }
        if (node.store != .var32 and node.store != .var64) continue;
        const child = (array.children orelse return error.InvalidArray)[leaf];
        const first = try checkedAdd(try offsetOf(child), root_index);
        const offsets = try bufferOf(child, 1);
        const wide = node.store == .var64;
        const stop = try checkedAdd(first, count);
        const present = if (validityBitmap(child)) |bitmap| bits.count(bitmap[0 .. (try checkedAdd(stop, 7)) / 8], first, count) else count;
        if (present == count) {
            cost += (try offsetAt(offsets, stop, wide)) -| (try offsetAt(offsets, first, wide));
            continue;
        }
        for (0..count) |k| {
            if (!validAt(child, first + k)) continue;
            cost += (try offsetAt(offsets, first + k + 1, wide)) -| (try offsetAt(offsets, first + k, wide));
        }
    }
    return cost;
}

/// Whether `flatRows` takes the rows of a leaf where they lie, however many. It converts
/// others into a batch, so its caller asks for some at a time.
pub fn lendsRows(records: *const Records, leaf: usize) bool {
    return switch (records.leaf_nodes[leaf].store) {
        .boolean, .fixed, .var32 => true,
        else => false,
    };
}

/// Rows `row..row + count` of leaf `leaf` of a flat struct array (see `isFlat`), one or
/// more. They lie in the array, or in `batch` when Arrow has another form for them than
/// Parquet; `batch` is emptied first. Values that are refused may be found late, so the
/// writer fails with them.
pub fn flatRows(records: *const Records, allocator: std.mem.Allocator, batch: *batch_mod.ColumnChunk, leaf: usize, array: *const Array, row: usize, count: usize) Error!batch_mod.FlatRows {
    const child = (array.children orelse return error.InvalidArray)[leaf];
    const first = try checkedAdd(try offsetOf(child), try checkedAdd(try offsetOf(array), row));
    if (lendsRows(records, leaf)) return lendRows(records.leaf_nodes[leaf], child, first, count);
    const node = records.leaf_nodes[leaf];
    batch.clear();
    batch.physical_type = node.physical;
    batch.type_length = @intCast(node.type_length);
    batch.max_definition_level = records.columns[leaf].max_definition_level;
    _ = try shredFlatLeaf(records, allocator, batch, leaf, child, first, count);
    return .of(batch, 0, count);
}

/// Values `first..first + count` of `child`, the array of a primitive node whose store
/// `lendsRows` names, as rows that lie in it.
fn lendRows(node: *const Node, child: *const Array, first: usize, count: usize) Error!batch_mod.FlatRows {
    if (child.dictionary != null) return error.UnsupportedFormat;
    const stop = try checkedAdd(first, count);
    const bitmap: []const u8 = if (validityBitmap(child)) |raw| raw[0 .. (try checkedAdd(stop, 7)) / 8] else &.{};
    const nulls = if (bitmap.len == 0) 0 else count - bits.count(bitmap, first, count);
    if (nulls > 0 and !node.nullable) return error.InvalidArray;
    const raw = try bufferOf(child, 1);
    return .{
        .len = count,
        .nulls = nulls,
        .validity = bitmap,
        .validity_start = first,
        .values = switch (node.store) {
            .boolean => .{ .boolean = .{ .bitmap = raw[0 .. (try checkedAdd(stop, 7)) / 8], .start = first } },
            .fixed => .{ .fixed = raw[try checkedMul(first, node.width)..try checkedMul(stop, node.width)] },
            .var32 => blk: {
                const offsets = @as([*]align(1) const u32, @ptrCast(raw + try checkedMul(first, 4)))[0 .. count + 1];
                // Offsets that ascend to one of 31 bits are not negative either.
                if (!batch_mod.ascends(offsets) or offsets[count] > std.math.maxInt(i32)) return error.InvalidArray;
                const data = (try bufferOf(child, 2))[0..offsets[count]];
                // ASCII values are valid UTF-8, so one scan of the run usually settles them all.
                if (node.utf8 and !bits.isAscii(data[offsets[0]..])) for (0..count) |k| {
                    if (validAt(child, first + k) and !utf8.isValid(data[offsets[k]..offsets[k + 1]])) return error.InvalidArray;
                };
                break :blk .{ .bytes = .{ .offsets = offsets, .data = data } };
            },
            else => unreachable,
        },
    };
}

/// How a primitive node's Arrow buffers become its Parquet values.
const Store = enum {
    boolean,
    /// INT32 holding an 8- or 16-bit integer, widened to 4 bytes.
    widen_i8,
    widen_u8,
    widen_i16,
    widen_u16,
    /// Fixed-width values stored as they are: `width` bytes each.
    fixed,
    /// Decimal128 stored as a big-endian fixed-length value of `width` bytes.
    decimal,
    /// Byte arrays with 32-bit or 64-bit offsets.
    var32,
    var64,
    /// Binary or UTF-8 view arrays: 16-byte views into the array's data buffers.
    view,
};

const Node = struct {
    name: []const u8,
    kind: enum { primitive, structure, list, map },
    nullable: bool,
    children: []*Node = &.{},
    /// The leaves of this subtree are `first_leaf..leaf_end`.
    first_leaf: usize = 0,
    leaf_end: usize = 0,
    /// Repetition level of a list's or map's elements, which is the parent's
    /// level plus one.
    element_rep: u16 = 0,
    /// Offsets of a list are 64-bit (`+L`).
    wide_offsets: bool = false,
    physical: metadata.PhysicalType = .boolean,
    type_length: i32 = 0,
    logical: ?metadata.LogicalType = null,
    store: Store = .boolean,
    /// Bytes per value slot of a fixed-width or widened or decimal value.
    width: usize = 0,
    /// Byte-array values must be valid UTF-8 (a string).
    utf8: bool = false,
};

fn formatOf(schema: *const Schema) Error![]const u8 {
    return std.mem.span(schema.format orelse return error.InvalidArray);
}

fn repetitionOf(node: *const Node) metadata.Repetition {
    return if (node.nullable) .optional else .required;
}

/// Gives a UTF-8 or binary primitive the Parquet annotation that its extension
/// names. `arrow.json` marks JSON on a UTF-8 field. Arrow has no extension for
/// ENUM or BSON, so `parquet.enum` and `parquet.bson` name them; BSON needs a
/// binary field and the others a UTF-8 one. Other extension names keep the
/// storage type.
fn extension(source: *const Schema, node: *Node) Error!void {
    const name = (try extensionName(source.metadata)) orelse return;
    const annotation: metadata.LogicalType = if (std.mem.eql(u8, name, "arrow.json"))
        .json
    else if (std.mem.eql(u8, name, "parquet.enum"))
        .@"enum"
    else if (std.mem.eql(u8, name, "parquet.bson"))
        .bson
    else
        return;
    const text = annotation != .bson;
    if (node.physical != .byte_array or node.utf8 != text) return error.InvalidSchema;
    node.logical = annotation;
}

/// The value of the `ARROW:extension:name` key in a field's metadata, or null.
/// The metadata is a native-endian int32 pair count, then each key and value as
/// an int32 length and its bytes. Its length is not stored, so the producer's
/// buffer must hold every pair it names.
fn extensionName(metadata_bytes: ?[*]const u8) Error!?[]const u8 {
    const raw = metadata_bytes orelse return null;
    var at: usize = 0;
    const pairs = try metadataCount(raw, &at);
    for (0..pairs) |_| {
        const key = try metadataBytes(raw, &at);
        const value = try metadataBytes(raw, &at);
        if (std.mem.eql(u8, key, "ARROW:extension:name")) return value;
    }
    return null;
}

fn metadataCount(raw: [*]const u8, at: *usize) Error!usize {
    const value = std.mem.readInt(i32, raw[at.*..][0..4], builtin.cpu.arch.endian());
    at.* += 4;
    return std.math.cast(usize, value) orelse error.InvalidSchema;
}

fn metadataBytes(raw: [*]const u8, at: *usize) Error![]const u8 {
    const length = try metadataCount(raw, at);
    const bytes = raw[at.*..][0..length];
    at.* += length;
    return bytes;
}

/// Builds the node tree from an Arrow schema, numbering the leaves.
const Builder = struct {
    arena: std.mem.Allocator,
    leaves: std.ArrayList(*Node) = .empty,

    fn node(builder: *Builder, source: *const Schema, parent_rep: u16) Error!*Node {
        const format = try formatOf(source);
        if (source.dictionary != null) return error.UnsupportedFormat;
        const name_text = if (source.name) |name| std.mem.span(name) else "";
        if (name_text.len == 0) return error.InvalidSchema;
        const name = try builder.arena.dupe(u8, name_text);
        const nullable = source.flags & 2 != 0;
        const result = try builder.arena.create(Node);
        result.* = .{ .name = name, .kind = .primitive, .nullable = nullable, .first_leaf = builder.leaves.items.len };
        if (std.mem.eql(u8, format, "+s")) {
            result.kind = .structure;
            result.children = try builder.children(source, parent_rep);
        } else if (std.mem.eql(u8, format, "+l") or std.mem.eql(u8, format, "+L")) {
            if (source.n_children != 1) return error.UnsupportedNesting;
            result.kind = .list;
            result.wide_offsets = format.len == 2 and format[1] == 'L';
            result.element_rep = parent_rep + 1;
            result.children = try builder.children(source, parent_rep + 1);
        } else if (std.mem.eql(u8, format, "+m")) {
            if (source.n_children != 1) return error.UnsupportedNesting;
            result.kind = .map;
            result.element_rep = parent_rep + 1;
            result.children = try builder.children(source, parent_rep + 1);
            const entries = result.children[0];
            if (entries.kind != .structure or entries.nullable or entries.children.len != 2) return error.UnsupportedNesting;
            if (entries.children[0].nullable) return error.UnsupportedNesting;
        } else if (std.mem.startsWith(u8, format, "+")) {
            return error.UnsupportedFormat;
        } else {
            try primitive(format, result);
            try extension(source, result);
            try builder.leaves.append(builder.arena, result);
        }
        result.leaf_end = builder.leaves.items.len;
        return result;
    }

    fn children(builder: *Builder, source: *const Schema, rep: u16) Error![]*Node {
        if (source.n_children == 0) return &.{};
        const count = std.math.cast(usize, source.n_children) orelse return error.InvalidSchema;
        const list = source.children orelse return error.InvalidArray;
        const result = try builder.arena.alloc(*Node, count);
        for (result, list[0..count]) |*child, source_child| child.* = try builder.node(source_child, rep);
        return result;
    }
};

fn set(node: *Node, physical: metadata.PhysicalType, length: i32, logical: ?metadata.LogicalType, store: Store, width: usize) void {
    node.physical = physical;
    node.type_length = length;
    node.utf8 = if (logical) |value| std.meta.activeTag(value) == .string else false;
    node.logical = logical;
    node.store = store;
    node.width = width;
}

/// Maps an Arrow primitive format to its Parquet physical and logical type,
/// and to the way its buffers are read.
fn primitive(format: []const u8, node: *Node) Error!void {
    if (std.mem.eql(u8, format, "b")) return set(node, .boolean, 0, null, .boolean, 1);
    if (std.mem.eql(u8, format, "c")) return set(node, .int32, 0, integer(8, true), .widen_i8, 4);
    if (std.mem.eql(u8, format, "C")) return set(node, .int32, 0, integer(8, false), .widen_u8, 4);
    if (std.mem.eql(u8, format, "s")) return set(node, .int32, 0, integer(16, true), .widen_i16, 4);
    if (std.mem.eql(u8, format, "S")) return set(node, .int32, 0, integer(16, false), .widen_u16, 4);
    if (std.mem.eql(u8, format, "i")) return set(node, .int32, 0, integer(32, true), .fixed, 4);
    if (std.mem.eql(u8, format, "I")) return set(node, .int32, 0, integer(32, false), .fixed, 4);
    if (std.mem.eql(u8, format, "l")) return set(node, .int64, 0, integer(64, true), .fixed, 8);
    if (std.mem.eql(u8, format, "L")) return set(node, .int64, 0, integer(64, false), .fixed, 8);
    if (std.mem.eql(u8, format, "e")) return set(node, .fixed_len_byte_array, 2, .float16, .fixed, 2);
    if (std.mem.eql(u8, format, "f")) return set(node, .float, 0, null, .fixed, 4);
    if (std.mem.eql(u8, format, "g")) return set(node, .double, 0, null, .fixed, 8);
    if (std.mem.eql(u8, format, "tdD")) return set(node, .int32, 0, .date, .fixed, 4);
    if (std.mem.eql(u8, format, "ttm")) return set(node, .int32, 0, .{ .time = .{ .unit = .millis, .adjusted_to_utc = true } }, .fixed, 4);
    if (std.mem.eql(u8, format, "ttu")) return set(node, .int64, 0, .{ .time = .{ .unit = .micros, .adjusted_to_utc = true } }, .fixed, 8);
    if (std.mem.eql(u8, format, "ttn")) return set(node, .int64, 0, .{ .time = .{ .unit = .nanos, .adjusted_to_utc = true } }, .fixed, 8);
    if (format.len >= 4 and std.mem.startsWith(u8, format, "ts") and format[3] == ':') {
        const unit: metadata.TimeUnit = switch (format[2]) {
            'm' => .millis,
            'u' => .micros,
            'n' => .nanos,
            else => return error.UnsupportedFormat,
        };
        const zone = format[4..];
        return set(node, .int64, 0, .{ .timestamp = .{ .unit = unit, .adjusted_to_utc = zone.len != 0 } }, .fixed, 8);
    }
    if (std.mem.eql(u8, format, "u")) return set(node, .byte_array, 0, .string, .var32, 0);
    if (std.mem.eql(u8, format, "z")) return set(node, .byte_array, 0, null, .var32, 0);
    if (std.mem.eql(u8, format, "U")) return set(node, .byte_array, 0, .string, .var64, 0);
    if (std.mem.eql(u8, format, "Z")) return set(node, .byte_array, 0, null, .var64, 0);
    if (std.mem.eql(u8, format, "vu")) return set(node, .byte_array, 0, .string, .view, 0);
    if (std.mem.eql(u8, format, "vz")) return set(node, .byte_array, 0, null, .view, 0);
    if (std.mem.startsWith(u8, format, "w:")) {
        const width = std.fmt.parseInt(u31, format[2..], 10) catch return error.UnsupportedFormat;
        if (width == 0) return error.UnsupportedFormat;
        return set(node, .fixed_len_byte_array, @intCast(width), null, .fixed, width);
    }
    if (std.mem.startsWith(u8, format, "d:")) {
        const rest = format[2..];
        const comma = std.mem.indexOfScalar(u8, rest, ',') orelse return error.UnsupportedFormat;
        const precision = std.fmt.parseInt(i32, rest[0..comma], 10) catch return error.UnsupportedFormat;
        const scale = std.fmt.parseInt(i32, rest[comma + 1 ..], 10) catch return error.UnsupportedFormat;
        if (precision < 1 or precision > 38 or scale < 0 or scale > precision) return error.UnsupportedFormat;
        const width = decimalBytes(@intCast(precision));
        return set(node, .fixed_len_byte_array, @intCast(width), .{ .decimal = .{ .precision = precision, .scale = scale } }, .decimal, width);
    }
    return error.UnsupportedFormat;
}

fn integer(bit_width: u8, signed: bool) metadata.LogicalType {
    return .{ .integer = .{ .bit_width = bit_width, .signed = signed } };
}

/// Bytes of a two's complement big-endian value that holds every decimal of
/// `precision` digits: the least n with 2^(8n-1) >= 10^precision.
fn decimalBytes(precision: u8) usize {
    var power: u128 = 1;
    for (0..precision) |_| power *= 10;
    for (1..16) |bytes| {
        if (@as(u128, 1) << @intCast(8 * bytes - 1) >= power) return bytes;
    }
    return 16;
}

fn exportNode(gpa: std.mem.Allocator, nodes: *std.ArrayList(metadata.SchemaNode), node: *const Node, repetition: metadata.Repetition) Error!void {
    switch (node.kind) {
        .primitive => {
            var result: metadata.SchemaNode = .{
                .name = node.name,
                .physical_type = node.physical,
                .type_length = if (node.physical == .fixed_len_byte_array) node.type_length else null,
                .repetition = repetition,
                .logical_type = node.logical,
            };
            if (node.logical) |logical| {
                result.converted_type = metadata.convertedOf(logical);
                switch (logical) {
                    .decimal => |decimal| {
                        result.precision = decimal.precision;
                        result.scale = decimal.scale;
                    },
                    else => {},
                }
            }
            try nodes.append(gpa, result);
        },
        .structure => {
            try nodes.append(gpa, .{ .name = node.name, .repetition = repetition, .num_children = @intCast(node.children.len) });
            for (node.children) |child| try exportNode(gpa, nodes, child, repetitionOf(child));
        },
        .list => {
            try nodes.append(gpa, .{ .name = node.name, .repetition = repetition, .num_children = 1, .converted_type = .list, .logical_type = .list });
            try nodes.append(gpa, .{ .name = "list", .repetition = .repeated, .num_children = 1 });
            const element = node.children[0];
            try exportNode(gpa, nodes, element, repetitionOf(element));
        },
        .map => {
            try nodes.append(gpa, .{ .name = node.name, .repetition = repetition, .num_children = 1, .converted_type = .map, .logical_type = .map });
            // Parquet names the parts of a map, whatever the Arrow schema calls them.
            const entries = node.children[0];
            try nodes.append(gpa, .{ .name = "key_value", .repetition = .repeated, .num_children = 2, .converted_type = .map_key_value });
            const parts = nodes.items.len;
            try exportNode(gpa, nodes, entries.children[0], .required);
            nodes.items[parts].name = "key";
            const value = nodes.items.len;
            try exportNode(gpa, nodes, entries.children[1], repetitionOf(entries.children[1]));
            nodes.items[value].name = "value";
        },
    }
}

/// State of one record's shredding: the leaves it writes and the bytes it adds.
const Shred = struct {
    allocator: std.mem.Allocator,
    records: *const Records,
    leaves: []batch_mod.ColumnChunk,
    entries: []batch_mod.LeafEntries,
    cost: usize = 0,
};

/// A primitive value in an Arrow array: its node and its physical index.
const Source = struct {
    node: *const Node,
    array: *const Array,
    index: usize,
};

/// Rows that a block holds at most, and the entries a node may have in it. The entries bound
/// the memory of the lanes: rows with long lists take smaller blocks.
pub const block_rows = 1024;
pub const block_entries = 64 * 1024;

/// An entry without a place in its array: its row, or a list or struct above it, is null, or
/// the list above it is empty.
const absent = std.math.maxInt(u32);

/// The entries of one node over the rows of a block, side by side.
const Lanes = struct {
    /// Where each entry lies in the node's parent, counted from the parent's first element, or `absent`.
    index: []const u32,
    /// The definition level it has if nothing below its parent is present.
    def: []const u16,
    /// Null while every entry starts a record.
    rep: ?[]const u16,
    /// A bound on `index`, above every place in it.
    limit: usize,
};

/// Storage of the lanes of nodes at one depth, kept from block to block.
pub const LaneBuffers = struct {
    index: std.ArrayList(u32) = .empty,
    def: std.ArrayList(u16) = .empty,
    rep: std.ArrayList(u16) = .empty,

    pub fn deinit(buffers: *LaneBuffers, allocator: std.mem.Allocator) void {
        buffers.index.deinit(allocator);
        buffers.def.deinit(allocator);
        buffers.rep.deinit(allocator);
    }
};

/// State of one block's shredding.
const Block = struct {
    shred: Shred,
    rows: usize,
    lent: []?batch_mod.FlatRows,
    /// One set of buffers for each depth.
    buffers: *std.ArrayList(LaneBuffers),

    fn at(block: *Block, depth: usize) error{OutOfMemory}!*LaneBuffers {
        while (block.buffers.items.len <= depth) try block.buffers.append(block.shred.allocator, .{});
        return &block.buffers.items[depth];
    }
};

/// Shreds the `count` rows of `array` from `row` on into the leaf buffers, as `shredRow` does
/// one row after the other, and returns the logical bytes they add. The rows of a flat leaf
/// that lie in the array as they are needed go to `lent` instead, and are valid as long as it
/// is. A block that fails may leave partial entries. It fails where a row would, and for more
/// entries than a block holds, so the caller goes through its rows one by one then.
pub fn shredBlock(records: *const Records, allocator: std.mem.Allocator, leaves: []batch_mod.ColumnChunk, lent: []?batch_mod.FlatRows, entries: []batch_mod.LeafEntries, buffers: *std.ArrayList(LaneBuffers), array: *const Array, row: usize, count: usize) (Error || error{BlockTooLarge})!usize {
    std.debug.assert(count > 0 and count <= block_rows);
    var block: Block = .{ .shred = .{ .allocator = allocator, .records = records, .leaves = leaves, .entries = entries }, .rows = count, .lent = lent, .buffers = buffers };
    if (row + count >= absent) return error.BlockTooLarge;
    var index: [block_rows]u32 = undefined;
    for (index[0..count], row..) |*place, k| place.* = @intCast(k);
    const def: [block_rows]u16 = @splat(0);
    try shredLanes(&block, records.root, array, .{ .index = index[0..count], .def = def[0..count], .rep = null, .limit = row + count }, 0);
    return block.shred.cost;
}

/// `shredNode` for the entries `given` of `node`'s parent, all at once.
fn shredLanes(block: *Block, node: *const Node, array: *const Array, given: Lanes, depth: usize) (Error || error{BlockTooLarge})!void {
    if (array.dictionary != null) return error.UnsupportedFormat;
    const base = try offsetOf(array);
    if (base >= absent or given.limit >= absent - base) return error.BlockTooLarge;
    const records = block.shred.records;
    const bitmap = validityBitmap(array);
    if (node.kind == .primitive and !records.nested[node.first_leaf] and follows(given.index)) {
        const leaf = node.first_leaf;
        const first = base + given.index[0];
        if (lendsRows(records, leaf)) {
            const rows = try lendRows(node, array, first, given.index.len);
            block.lent[leaf] = rows;
            block.shred.cost += rows.logicalBytes(records.columns[leaf].max_definition_level > 0);
        } else block.shred.cost += try shredFlatLeaf(records, block.shred.allocator, &block.shred.leaves[leaf], leaf, array, first, given.index.len);
        return;
    }
    var lanes = given;
    if (base != 0 or bitmap != null or node.nullable) {
        const buffers = try block.at(depth);
        const count = given.index.len;
        try buffers.index.resize(block.shred.allocator, count);
        try buffers.def.resize(block.shred.allocator, count);
        const index = buffers.index.items;
        const def = buffers.def.items;
        const step: u16 = @intFromBool(node.nullable);
        const shift: u32 = @intCast(base);
        if (bitmap) |bits_of| {
            var nulls = false;
            if (follows(given.index)) {
                const first = given.index[0] + shift;
                nulls = runLanes(bits_of[0 .. (first + count + 7) / 8], first, step, given.def, index, def);
            } else for (index, def, given.index, given.def) |*place, *level, from, outer| {
                const there = from != absent;
                const at = if (there) from + shift else 0;
                const valid = there and bitAt(bits_of, at);
                nulls = nulls or (there and !valid);
                place.* = if (valid) at else absent;
                level.* = outer + (step & @intFromBool(valid));
            }
            if (nulls and !node.nullable) return error.InvalidArray;
        } else shiftLanes(given, shift, step, index, def);
        lanes = .{ .index = index, .def = def, .rep = given.rep, .limit = given.limit + base };
    }
    switch (node.kind) {
        .primitive => try appendLanes(block, node, array, lanes),
        .structure => {
            if (!childrenMatch(array, node.children.len)) return error.InvalidArray;
            const children = array.children orelse return error.InvalidArray;
            for (node.children, children[0..node.children.len]) |child, child_array| try shredLanes(block, child, child_array, lanes, depth + 1);
        },
        .list, .map => {
            if (!childrenMatch(array, 1)) return error.InvalidArray;
            const elements = (array.children orelse return error.InvalidArray)[0];
            const buffers = try block.at(depth + 1);
            const limit = if (node.wide_offsets) try elementLanes(true, block, buffers, node, array, lanes) else try elementLanes(false, block, buffers, node, array, lanes);
            try shredLanes(block, node.children[0], elements, .{ .index = buffers.index.items, .def = buffers.def.items, .rep = buffers.rep.items, .limit = limit }, depth + 2);
        },
    }
}

/// Fills `buffers` with the entries of a list's elements: one for each element, and one
/// `absent` for a null or empty list. Returns a bound on the elements' places.
fn elementLanes(comptime wide: bool, block: *Block, buffers: *LaneBuffers, node: *const Node, array: *const Array, lanes: Lanes) (Error || error{BlockTooLarge})!usize {
    const allocator = block.shred.allocator;
    const offsets = try bufferOf(array, 1);
    inline for (.{ "index", "def", "rep" }) |name| {
        @field(buffers, name).clearRetainingCapacity();
        try @field(buffers, name).ensureTotalCapacity(allocator, 2 * lanes.index.len);
    }
    var limit: usize = 0;
    for (lanes.index, lanes.def, 0..) |place, def, i| {
        const rep = if (lanes.rep) |levels| levels[i] else 0;
        const begin, const end = if (place == absent) .{ 0, 0 } else .{ try offsetAt(offsets, place, wide), try offsetAt(offsets, place + 1, wide) };
        if (end < begin) return error.InvalidArray;
        const count = @max(end - begin, 1);
        if (count > block_entries - buffers.index.items.len) return error.BlockTooLarge;
        if (end >= absent) return error.BlockTooLarge;
        inline for (.{ "index", "def", "rep" }) |name| try @field(buffers, name).ensureUnusedCapacity(allocator, count);
        buffers.rep.appendAssumeCapacity(rep);
        if (begin == end) {
            buffers.index.appendAssumeCapacity(absent);
            buffers.def.appendAssumeCapacity(def);
            continue;
        }
        limit = @max(limit, end);
        for (begin..end) |element| {
            buffers.index.appendAssumeCapacity(@intCast(element));
            buffers.def.appendAssumeCapacity(def + 1);
        }
        for (1..count) |_| buffers.rep.appendAssumeCapacity(node.element_rep);
    }
    return limit;
}

// Zig makes no vector code of a loop by itself, so the loops over entries name their vectors.
const lane_count = level_bits.block;
const Places = @Vector(lane_count, u32);
const Levels = @Vector(lane_count, u16);
const all_absent: Places = @splat(absent);

/// The places from `first` on.
inline fn placesFrom(first: usize) Places {
    return @as(Places, @splat(@intCast(first))) +% std.simd.iota(u32, lane_count);
}

/// Sets the places and levels of entries that are the run of an array from `first` on: a
/// valid one lies `step` levels above the level it has `outside`. Returns whether one is null.
fn runLanes(validity: []const u8, first: u32, step: u16, outside: []const u16, index: []u32, def: []u16) bool {
    var missing: u64 = 0;
    var k: usize = 0;
    while (k + lane_count <= index.len) : (k += lane_count) {
        const word = bits.load64(validity, first + k);
        const valid: @Vector(lane_count, bool) = @bitCast(word);
        index[k..][0..lane_count].* = @select(u32, valid, placesFrom(first + k), all_absent);
        const outer: Levels = outside[k..][0..lane_count].*;
        def[k..][0..lane_count].* = @select(u16, valid, outer + @as(Levels, @splat(step)), outer);
        missing |= ~word;
    }
    for (index[k..], def[k..], outside[k..], k..) |*place, *level, outer, i| {
        const valid = bits.get(validity, first + i);
        place.* = if (valid) first + @as(u32, @intCast(i)) else absent;
        level.* = outer + (step & @intFromBool(valid));
        missing |= @intFromBool(!valid);
    }
    return missing != 0;
}

/// Moves the places of the entries `given` that are there by `shift`, and their levels by `step`.
fn shiftLanes(given: Lanes, shift: u32, step: u16, index: []u32, def: []u16) void {
    var k: usize = 0;
    while (k + lane_count <= index.len) : (k += lane_count) {
        const from: Places = given.index[k..][0..lane_count].*;
        const there = from != all_absent;
        index[k..][0..lane_count].* = @select(u32, there, from +% @as(Places, @splat(shift)), all_absent);
        const outer: Levels = given.def[k..][0..lane_count].*;
        def[k..][0..lane_count].* = @select(u16, there, outer + @as(Levels, @splat(step)), outer);
    }
    for (index[k..], def[k..], given.index[k..], given.def[k..]) |*place, *level, from, outer| {
        const there = from != absent;
        place.* = if (there) from +% shift else absent;
        level.* = outer + (step & @intFromBool(there));
    }
}

/// How many of the entries have a place.
fn countPresent(index: []const u32) usize {
    var count: usize = 0;
    var k: usize = 0;
    while (k + lane_count <= index.len) : (k += lane_count) {
        const there: u64 = @bitCast(@as(Places, index[k..][0..lane_count].*) != all_absent);
        count += @popCount(there);
    }
    for (index[k..]) |place| count += @intFromBool(place != absent);
    return count;
}

/// Whether the places follow each other without a gap, so that they are one run of the array.
fn follows(index: []const u32) bool {
    const first = index[0];
    if (first == absent) return false;
    var k: usize = 0;
    while (k + lane_count <= index.len) : (k += lane_count) {
        if (@reduce(.Or, @as(Places, index[k..][0..lane_count].*) != placesFrom(first + k))) return false;
    }
    for (index[k..], k..) |place, i| if (place != first + i) return false;
    return true;
}

/// Appends the entries `lanes` of the leaf `node`, whose places are those in `array`'s buffers.
fn appendLanes(block: *Block, node: *const Node, array: *const Array, lanes: Lanes) Error!void {
    const leaf = node.first_leaf;
    const shred = &block.shred;
    const column = &shred.records.columns[leaf];
    if (!shred.records.nested[leaf]) {
        for (lanes.index, lanes.def) |place, def| try appendFlat(shred, leaf, def, if (place == absent) null else .{ .node = node, .array = array, .index = place });
        return;
    }
    const entries = &shred.entries[leaf];
    const allocator = shred.allocator;
    const count = lanes.index.len;
    try entries.def_levels.appendSlice(allocator, lanes.def);
    if (column.max_repetition_level > 0) {
        if (lanes.rep) |levels| try entries.rep_levels.appendSlice(allocator, levels) else try entries.rep_levels.appendNTimes(allocator, 0, count);
    }
    const slots = level_bits.countAtLeast(lanes.def, column.element_definition_level);
    shred.cost += count * 2 * (@as(usize, @intFromBool(column.max_definition_level > 0)) + @intFromBool(column.max_repetition_level > 0));
    if (column.max_definition_level > 0) shred.cost += slots;
    entries.len += count;
    entries.row_count += block.rows;
    const present = countPresent(lanes.index);
    entries.values += present;
    switch (node.store) {
        .boolean => {
            shred.cost += slots;
            if (present == 0) return;
            const bitmap = try bufferOf(array, 1);
            try entries.plain.ensureUnusedCapacity(allocator, present);
            for (lanes.index) |place| if (place != absent) entries.plain.appendAssumeCapacity(@intFromBool(bitAt(bitmap, place)));
        },
        .var32, .var64, .view => {
            shred.cost += 4 * slots;
            if (present == 0) return;
            const stored = try appendByteArrays(allocator, entries, node, array, lanes.index, present);
            shred.cost += stored;
            entries.value_bytes += stored;
            if (entries.value_bytes > std.math.maxInt(u32)) return error.OffsetOverflow;
        },
        else => {
            shred.cost += node.width * slots;
            if (present == 0) return;
            const dst = try entries.plain.addManyAsSlice(allocator, present * node.width);
            if (node.store == .fixed) {
                const raw = try bufferOf(array, 1);
                if (follows(lanes.index)) {
                    const from = try checkedMul(lanes.index[0], node.width);
                    @memcpy(dst, raw[from..][0..dst.len]);
                    return;
                }
                switch (node.width) {
                    inline 1, 2, 4, 8, 12, 16 => |width| return gatherFixed(width, dst, raw, lanes.index),
                    else => {},
                }
            }
            var k: usize = 0;
            for (lanes.index) |place| {
                if (place == absent) continue;
                try copyFixed(node, .{ .node = node, .array = array, .index = place }, dst[k * node.width ..][0..node.width]);
                k += 1;
            }
        },
    }
}

/// Copies the present values of `width` bytes to `dst`, which has exactly their room.
fn gatherFixed(comptime width: usize, dst: []u8, raw: [*]const u8, index: []const u32) void {
    var k: usize = 0;
    for (index) |place| {
        if (place == absent) continue;
        dst[k * width ..][0..width].* = raw[@as(usize, place) * width ..][0..width].*;
        k += 1;
    }
}

/// Appends the present byte arrays with their lengths before them, and returns their bytes.
fn appendByteArrays(allocator: std.mem.Allocator, entries: *batch_mod.LeafEntries, node: *const Node, array: *const Array, index: []const u32, present: usize) Error!usize {
    return switch (node.store) {
        .var32 => appendOffsetArrays(false, allocator, entries, node, array, index, present),
        .var64 => appendOffsetArrays(true, allocator, entries, node, array, index, present),
        else => {
            var stored: usize = 0;
            for (index) |place| {
                if (place == absent) continue;
                const bytes = try viewBytes(array, place);
                if (node.utf8 and !bits.isAscii(bytes) and !utf8.isValid(bytes)) return error.InvalidArray;
                try entries.plain.ensureUnusedCapacity(allocator, 4 + bytes.len);
                appendPrefixed(&entries.plain, bytes);
                stored += bytes.len;
            }
            return stored;
        },
    };
}

/// `appendByteArrays` for arrays with offsets. The first pass checks the offsets and sums the
/// lengths, so the second one copies into room that is there.
fn appendOffsetArrays(comptime wide: bool, allocator: std.mem.Allocator, entries: *batch_mod.LeafEntries, node: *const Node, array: *const Array, index: []const u32, present: usize) Error!usize {
    const offsets = try bufferOf(array, 1);
    var total: usize = 0;
    var first: usize = std.math.maxInt(usize);
    var last: usize = 0;
    for (index) |place| {
        if (place == absent) continue;
        const begin = try offsetAt(offsets, place, wide);
        const end = try offsetAt(offsets, @as(usize, place) + 1, wide);
        if (end < begin) return error.InvalidArray;
        total = try checkedAdd(total, end - begin);
        first = @min(first, begin);
        last = @max(last, end);
    }
    if (total > std.math.maxInt(u32)) return error.OffsetOverflow;
    const data = try bufferOf(array, 2);
    // ASCII values are valid UTF-8. The values mostly lie side by side, so one scan of their
    // part of the data usually settles them all.
    const ascii = !node.utf8 or (last - first <= 2 * total and bits.isAscii(data[first..last]));
    try entries.plain.ensureUnusedCapacity(allocator, try checkedAdd(total, 4 * present));
    for (index) |place| {
        if (place == absent) continue;
        const bytes = data[offsetAt(offsets, place, wide) catch unreachable .. offsetAt(offsets, @as(usize, place) + 1, wide) catch unreachable];
        if (!ascii and !bits.isAscii(bytes) and !utf8.isValid(bytes)) return error.InvalidArray;
        appendPrefixed(&entries.plain, bytes);
    }
    return total;
}

/// Appends the length of `bytes` and then `bytes` to `list`, which has the room.
inline fn appendPrefixed(list: *std.ArrayList(u8), bytes: []const u8) void {
    const dst = list.addManyAsSliceAssumeCapacity(4 + bytes.len);
    std.mem.writeInt(u32, dst[0..4], @intCast(bytes.len), .little);
    plain.copyBytes(dst[4..], bytes);
}

/// Writes the entries of `node` for row `row` of `array`. `def` is the
/// definition level of the parent when it is present, and `rep` the repetition
/// level of the first entry this subtree writes. A row of a list or map adds
/// one entry per element; its first element carries `rep`, the others the
/// element level.
fn shredNode(ctx: *Shred, node: *const Node, array: *const Array, row: usize, def: u16, rep: u16) Error!void {
    if (array.dictionary != null) return error.UnsupportedFormat;
    const index = (try offsetOf(array)) + row;
    if (!validAt(array, index)) {
        if (!node.nullable) return error.InvalidArray;
        return emitEmpty(ctx, node, def, rep);
    }
    const present = def + @intFromBool(node.nullable);
    switch (node.kind) {
        .primitive => try appendEntry(ctx, node.first_leaf, present, rep, .{ .node = node, .array = array, .index = index }),
        .structure => {
            if (!childrenMatch(array, node.children.len)) return error.InvalidArray;
            const children = array.children orelse return error.InvalidArray;
            for (node.children, children[0..node.children.len]) |child, child_array| try shredNode(ctx, child, child_array, index, present, rep);
        },
        .list, .map => {
            if (!childrenMatch(array, 1)) return error.InvalidArray;
            const range = try listRange(array, index, node.wide_offsets);
            if (range.end == range.begin) return emitEmpty(ctx, node, present, rep);
            const elements = (array.children orelse return error.InvalidArray)[0];
            var element = range.begin;
            while (element < range.end) : (element += 1) {
                try shredNode(ctx, node.children[0], elements, element, present + 1, if (element == range.begin) rep else node.element_rep);
            }
        },
    }
}

/// Writes one entry for every leaf under `node`, each with no value slot below
/// its element level: a null parent or an empty list.
fn emitEmpty(ctx: *Shred, node: *const Node, def: u16, rep: u16) Error!void {
    for (node.first_leaf..node.leaf_end) |leaf| try appendEntry(ctx, leaf, def, rep, null);
}

/// Appends one entry of a leaf. `source` is null for an entry with no value.
fn appendEntry(ctx: *Shred, leaf: usize, def: u16, rep: u16, source: ?Source) Error!void {
    return if (ctx.records.nested[leaf]) appendNested(ctx, leaf, def, rep, source) else appendFlat(ctx, leaf, def, source);
}

/// Appends one row of a flat leaf to its batch.
fn appendFlat(ctx: *Shred, leaf: usize, def: u16, source: ?Source) Error!void {
    const nullable = ctx.records.columns[leaf].max_definition_level > 0;
    const batch = &ctx.leaves[leaf];
    const allocator = ctx.allocator;
    const index = batch.value_count;
    const valid = source != null and def == @intFromBool(nullable);
    if (nullable) {
        if (index % 8 == 0) try batch.validity_bits.append(allocator, 0);
        // Written without a branch: validity varies from entry to entry.
        const mask = @as(u8, 1) << @intCast(index & 7);
        const byte = &batch.validity_bits.items[index >> 3];
        byte.* = (byte.* & ~mask) | (@as(u8, @intFromBool(valid)) * mask);
        ctx.cost += 3;
    }
    const node = ctx.records.leaf_nodes[leaf];
    switch (node.store) {
        .boolean => {
            if (index % 8 == 0) try batch.value_bytes.append(allocator, 0);
            const bit = if (source) |value| valid and bitAt(try bufferOf(value.array, 1), value.index) else false;
            bits.set(batch.value_bytes.items, index, bit);
            ctx.cost += 1;
        },
        .var32, .var64, .view => {
            if (batch.offsets.items.len == 0) try batch.offsets.append(allocator, 0);
            if (valid) {
                const bytes = try elementBytes(node, source.?);
                if (node.utf8 and !bits.isAscii(bytes) and !utf8.isValid(bytes)) return error.InvalidArray;
                try batch.bytes.appendSlice(allocator, bytes);
                ctx.cost += 4 + bytes.len;
            } else ctx.cost += 4;
            if (batch.bytes.items.len > std.math.maxInt(u32)) return error.OffsetOverflow;
            try batch.offsets.append(allocator, @intCast(batch.bytes.items.len));
        },
        .fixed, .decimal, .widen_i8, .widen_u8, .widen_i16, .widen_u16 => {
            const dst = try batch.value_bytes.addManyAsSlice(allocator, node.width);
            if (valid) try copyFixed(node, source.?, dst) else @memset(dst, 0);
            ctx.cost += node.width;
        },
    }
    batch.len += 1;
    batch.row_count += 1;
    batch.value_count += 1;
    batch.null_slots += @intFromBool(!valid);
    batch.null_entries = batch.null_slots;
}

/// Appends one entry of a nested leaf: its levels, and its value's PLAIN bytes
/// when it holds one. The logical bytes it adds count null and empty slots as
/// `appendFlat` counts them.
fn appendNested(ctx: *Shred, leaf: usize, def: u16, rep: u16, source: ?Source) Error!void {
    const column = &ctx.records.columns[leaf];
    const entries = &ctx.entries[leaf];
    const allocator = ctx.allocator;
    try entries.def_levels.append(allocator, def);
    if (column.max_repetition_level > 0) try entries.rep_levels.append(allocator, rep);
    entries.len += 1;
    if (rep == 0) entries.row_count += 1;
    ctx.cost += 2 * (@as(usize, @intFromBool(column.max_definition_level > 0)) + @intFromBool(column.max_repetition_level > 0));
    if (def < column.element_definition_level) return;
    if (column.max_definition_level > 0) ctx.cost += 1;
    const valid = source != null and def == column.max_definition_level;
    const node = ctx.records.leaf_nodes[leaf];
    switch (node.store) {
        .var32, .var64, .view => {
            ctx.cost += 4;
            if (!valid) return;
            const bytes = try elementBytes(node, source.?);
            if (node.utf8 and !bits.isAscii(bytes) and !utf8.isValid(bytes)) return error.InvalidArray;
            entries.value_bytes += bytes.len;
            if (entries.value_bytes > std.math.maxInt(u32)) return error.OffsetOverflow;
            try entries.plain.ensureUnusedCapacity(allocator, 4 + bytes.len);
            appendPrefixed(&entries.plain, bytes);
            ctx.cost += bytes.len;
        },
        else => {
            ctx.cost += node.width;
            if (!valid) return;
            try entries.plain.ensureUnusedCapacity(allocator, node.width);
            try copyFixed(node, source.?, entries.plain.addManyAsSliceAssumeCapacity(node.width));
        },
    }
    entries.values += 1;
}

/// Copies one fixed-width value into `dst`, widening or re-encoding it.
fn copyFixed(node: *const Node, value: Source, dst: []u8) Error!void {
    const raw = try bufferOf(value.array, 1);
    switch (node.store) {
        .boolean => dst[0] = @intFromBool(bitAt(raw, value.index)),
        // Comptime-sized copies for the common 4- and 8-byte widths. The index is
        // the producer's, so each byte position is a checked product.
        .fixed => {
            const at = try checkedMul(value.index, node.width);
            switch (node.width) {
                4 => dst[0..4].* = raw[at..][0..4].*,
                8 => dst[0..8].* = raw[at..][0..8].*,
                else => @memcpy(dst, raw[at..][0..node.width]),
            }
        },
        .widen_i8 => std.mem.writeInt(i32, dst[0..4], @as(i8, @bitCast(raw[value.index])), .little),
        .widen_u8 => std.mem.writeInt(i32, dst[0..4], raw[value.index], .little),
        .widen_i16 => std.mem.writeInt(i32, dst[0..4], std.mem.readInt(i16, raw[try checkedMul(value.index, 2)..][0..2], .little), .little),
        .widen_u16 => std.mem.writeInt(i32, dst[0..4], std.mem.readInt(u16, raw[try checkedMul(value.index, 2)..][0..2], .little), .little),
        .decimal => {
            const source = raw[try checkedMul(value.index, 16)..][0..16];
            const n = node.width;
            const sign: u8 = if (source[n - 1] & 0x80 != 0) 0xFF else 0;
            for (source[n..]) |byte| if (byte != sign) return error.DecimalOutOfRange;
            for (0..n) |i| dst[i] = source[n - 1 - i];
        },
        else => unreachable,
    }
}

/// The bytes of a valid byte-array element of `node`: its range in the data
/// buffer for offsets, or the value its view names.
fn elementBytes(node: *const Node, value: Source) Error![]const u8 {
    if (node.store == .view) return viewBytes(value.array, value.index);
    const offsets = try bufferOf(value.array, 1);
    const wide = node.store == .var64;
    const begin = try offsetAt(offsets, value.index, wide);
    const end = try offsetAt(offsets, value.index + 1, wide);
    if (end < begin) return error.InvalidArray;
    const data = try bufferOf(value.array, 2);
    return data[begin..end];
}

/// The length of the value of view `index` of a view array.
fn viewLength(array: *const Array, index: usize) Error!usize {
    const views = try bufferOf(array, 1);
    const view = views[try checkedMul(index, view_bytes)..][0..view_bytes];
    return std.math.cast(usize, std.mem.readInt(i32, view[0..4], .little)) orelse error.InvalidArray;
}

/// The bytes of the value of view `index` of a view array. A value of at most
/// 12 bytes is stored in its view. A longer one names a data buffer, `2 + index`
/// of the array's buffers, and an offset in it, and must lie within the size that
/// the variadic sizes buffer, the last buffer, gives that data buffer.
fn viewBytes(array: *const Array, index: usize) Error![]const u8 {
    const views = try bufferOf(array, 1);
    const view = views[try checkedMul(index, view_bytes)..][0..view_bytes];
    const length = try viewLength(array, index);
    if (length <= view_inline_max) return view[4..][0..length];
    if (array.n_buffers < 4) return error.InvalidArray;
    const buffer = std.math.cast(usize, std.mem.readInt(i32, view[8..12], .little)) orelse return error.InvalidArray;
    const offset = std.math.cast(usize, std.mem.readInt(i32, view[12..16], .little)) orelse return error.InvalidArray;
    const data_buffers = @as(usize, @intCast(array.n_buffers)) - 3;
    if (buffer >= data_buffers) return error.InvalidArray;
    const sizes = try bufferOf(array, @intCast(array.n_buffers - 1));
    const size = std.math.cast(usize, std.mem.readInt(i64, sizes[try checkedMul(buffer, 8)..][0..8], .little)) orelse return error.InvalidArray;
    if (offset > size or length > size - offset) return error.InvalidArray;
    const data = try bufferOf(array, 2 + buffer);
    return data[offset..][0..length];
}

/// The range of values of list element `index` in its child array: the child's
/// logical indices `begin..end`.
const ListRange = struct { begin: usize, end: usize };

fn listRange(array: *const Array, index: usize, wide: bool) Error!ListRange {
    const offsets = try bufferOf(array, 1);
    const begin = try offsetAt(offsets, index, wide);
    const end = try offsetAt(offsets, index + 1, wide);
    if (end < begin) return error.InvalidArray;
    return .{ .begin = begin, .end = end };
}

/// Reads offset `index` of an offsets buffer as a non-negative count.
fn offsetAt(offsets: [*]const u8, index: usize, wide: bool) Error!usize {
    const at = try checkedMul(index, if (wide) 8 else 4);
    const value: i64 = if (wide) std.mem.readInt(i64, offsets[at..][0..8], .little) else std.mem.readInt(i32, offsets[at..][0..4], .little);
    if (value < 0) return error.InvalidArray;
    return std.math.cast(usize, value) orelse error.OffsetOverflow;
}

/// Data buffer `index` of an array, which must exist.
fn bufferOf(array: *const Array, index: usize) Error![*]const u8 {
    if (array.n_buffers <= index) return error.InvalidArray;
    const buffers = array.buffers orelse return error.InvalidArray;
    const raw = buffers[index] orelse return error.InvalidArray;
    return @ptrCast(raw);
}

/// The physical index of logical element 0 of `array` in its buffers.
fn offsetOf(array: *const Array) Error!usize {
    return std.math.cast(usize, array.offset) orelse error.InvalidArray;
}

/// `a + b` for a foreign offset or length; an overflowing sum is an invalid array.
pub fn checkedAdd(a: usize, b: usize) error{InvalidArray}!usize {
    return std.math.add(usize, a, b) catch error.InvalidArray;
}

/// `a * b` for a foreign count or width; an overflowing product is an invalid array.
pub fn checkedMul(a: usize, b: usize) error{InvalidArray}!usize {
    return std.math.mul(usize, a, b) catch error.InvalidArray;
}

/// Releases the children and dictionary of an `Array` or `Schema` whose
/// producer owns them, as the C Data release callback must before it returns.
pub fn releaseChildren(descriptor: anytype) void {
    if (descriptor.children) |children| for (children[0..@intCast(descriptor.n_children)]) |child| {
        if (child.release) |release| release(child);
    };
    if (descriptor.dictionary) |dictionary| {
        if (dictionary.release) |release| release(dictionary);
    }
}

fn childrenMatch(array: *const Array, count: usize) bool {
    return array.n_children >= 0 and @as(u64, @intCast(array.n_children)) == count;
}

/// Whether the element at physical index `index` is valid: true without a
/// validity buffer.
fn validAt(array: *const Array, index: usize) bool {
    if (array.n_buffers == 0) return true;
    const buffers = array.buffers orelse return true;
    const raw = buffers[0] orelse return true;
    const bitmap: [*]const u8 = @ptrCast(raw);
    return (bitmap[index >> 3] >> @intCast(index & 7)) & 1 == 1;
}

/// The bit at physical index `index` of a bitmap.
fn bitAt(bitmap: [*]const u8, index: usize) bool {
    return (bitmap[index >> 3] >> @intCast(index & 7)) & 1 == 1;
}

/// The validity bitmap of an array, or null when it has none (every element
/// is valid).
fn validityBitmap(array: *const Array) ?[*]const u8 {
    if (array.n_buffers == 0) return null;
    const buffers = array.buffers orelse return null;
    const raw = buffers[0] orelse return null;
    return @ptrCast(raw);
}

/// Widens little-endian integers of type `T` to INT32 values, sixteen at a time.
fn widenRun(comptime T: type, dst: []u8, source: []const u8) void {
    const lanes = 16;
    const size = @sizeOf(T);
    const count = source.len / size;
    var k: usize = 0;
    if (builtin.cpu.arch.endian() == .little) while (k + lanes <= count) : (k += lanes) {
        const narrow = bits.loadAs(@Vector(lanes, T), source[k * size ..][0 .. lanes * size]);
        bits.storeAs(@Vector(lanes, i32), dst[k * 4 ..][0 .. lanes * 4], narrow);
    };
    while (k < count) : (k += 1) std.mem.writeInt(i32, dst[k * 4 ..][0..4], std.mem.readInt(T, source[k * size ..][0..size], .little), .little);
}

/// Writes decimals of 16 little-endian bytes as `width` big-endian bytes. A present
/// value that does not fit is refused; `present` is null when every value is.
fn decimalRun(comptime width: usize, dst: []u8, source: []const u8, present: ?[*]const u8, first: usize) Error!void {
    const spare = 8 * (16 - width);
    for (0..source.len / 16) |k| {
        const value = std.mem.littleToNative(i128, bits.loadAs(i128, source[k * 16 ..][0..16]));
        // The value's low bytes, moved to the top and back, give it again when it fits.
        const top = value << spare;
        if (top >> spare != value and (present == null or bitAt(present.?, first + k))) return error.DecimalOutOfRange;
        var big: [16]u8 = undefined;
        bits.storeAs(i128, &big, std.mem.nativeToBig(i128, top));
        dst[k * width ..][0..width].* = big[0..width].*;
    }
}

/// Appends rows `first..first + count` of a flat leaf whose rows cannot be lent (see
/// `lendsRows`) to `batch` and returns the logical bytes they add. `first` is the physical
/// index of the first row in `child`.
fn shredFlatLeaf(records: *const Records, allocator: std.mem.Allocator, batch: *batch_mod.ColumnChunk, leaf: usize, child: *const Array, first: usize, count: usize) Error!usize {
    const column = records.columns[leaf];
    const node = records.leaf_nodes[leaf];
    if (child.dictionary != null) return error.UnsupportedFormat;
    const nullable = column.max_definition_level > 0;
    const bitmap = validityBitmap(child);
    const first_value = batch.value_count;
    const stop = try checkedAdd(first, count);
    const nulls: usize = if (bitmap) |present| count - bits.count(present[0 .. (try checkedAdd(stop, 7)) / 8], first, count) else 0;
    if (nulls > 0 and !node.nullable) return error.InvalidArray;
    if (nullable) {
        const bytes = (first_value + count + 7) / 8;
        if (bytes > batch.validity_bits.items.len) bits.fillBytes(try batch.validity_bits.addManyAsSlice(allocator, bytes - batch.validity_bits.items.len), 0);
        if (nulls == 0) {
            bits.fill(batch.validity_bits.items, first_value, count, true);
        } else for (0..count) |k| {
            bits.set(batch.validity_bits.items, first_value + k, bitmap == null or bitAt(bitmap.?, first + k));
        }
    }
    var cost: usize = if (nullable) 3 * count else 0;
    switch (node.store) {
        .boolean, .fixed, .var32 => unreachable,
        .decimal, .widen_i8, .widen_u8, .widen_i16, .widen_u16 => {
            const width = node.width;
            const dst = try batch.value_bytes.addManyAsSlice(allocator, try checkedMul(count, width));
            const raw = try bufferOf(child, 1);
            const source_width: usize = switch (node.store) {
                .decimal => 16,
                .widen_i16, .widen_u16 => 2,
                else => 1,
            };
            const source = raw[try checkedMul(first, source_width)..try checkedMul(stop, source_width)];
            const present: ?[*]const u8 = if (nulls == 0) null else bitmap;
            switch (node.store) {
                .decimal => switch (width) {
                    inline 1...16 => |known| try decimalRun(known, dst, source, present, first),
                    else => return error.UnsupportedFormat,
                },
                .widen_i8 => widenRun(i8, dst, source),
                .widen_u8 => widenRun(u8, dst, source),
                .widen_i16 => widenRun(i16, dst, source),
                .widen_u16 => widenRun(u16, dst, source),
                else => unreachable,
            }
            // The slot of a null holds zeros, whatever the producer left in it.
            if (present) |marked| for (0..count) |k| {
                if (!bitAt(marked, first + k)) @memset(dst[k * width ..][0..width], 0);
            };
            cost += count * width;
        },
        .view => {
            if (batch.offsets.items.len == 0) try batch.offsets.append(allocator, 0);
            try batch.offsets.ensureUnusedCapacity(allocator, count);
            cost += 4 * count;
            for (0..count) |k| {
                const index = first + k;
                if (bitmap == null or bitAt(bitmap.?, index)) {
                    const bytes = try viewBytes(child, index);
                    if (node.utf8 and !bits.isAscii(bytes) and !utf8.isValid(bytes)) return error.InvalidArray;
                    try batch.bytes.appendSlice(allocator, bytes);
                    cost += bytes.len;
                }
                if (batch.bytes.items.len > std.math.maxInt(u32)) return error.OffsetOverflow;
                batch.offsets.appendAssumeCapacity(@intCast(batch.bytes.items.len));
            }
        },
        .var64 => {
            if (batch.offsets.items.len == 0) try batch.offsets.append(allocator, 0);
            const offsets = try bufferOf(child, 1);
            try batch.offsets.ensureUnusedCapacity(allocator, count);
            cost += 4 * count;
            if (nulls == 0) {
                // Every value is present, so the values are one run of the data buffer.
                const data = try bufferOf(child, 2);
                const base = try offsetAt(offsets, first, true);
                const last = try offsetAt(offsets, try checkedAdd(first, count), true);
                // ASCII values are valid UTF-8, so one scan of the run usually settles them all.
                const ascii = !node.utf8 or last < base or bits.isAscii(data[base..last]);
                const stored = batch.bytes.items.len;
                var previous = base;
                for (0..count) |k| {
                    const end = try offsetAt(offsets, first + k + 1, true);
                    if (end < previous) return error.InvalidArray;
                    if (!ascii and !utf8.isValid(data[previous..end])) return error.InvalidArray;
                    cost += end - previous;
                    previous = end;
                    const total = stored + (end - base);
                    if (total > std.math.maxInt(u32)) return error.OffsetOverflow;
                    batch.offsets.appendAssumeCapacity(@intCast(total));
                }
                try batch.bytes.appendSlice(allocator, data[base..previous]);
            } else for (0..count) |k| {
                const index = first + k;
                if (bitAt(bitmap.?, index)) {
                    const begin = try offsetAt(offsets, index, true);
                    const end = try offsetAt(offsets, index + 1, true);
                    if (end < begin) return error.InvalidArray;
                    const data = try bufferOf(child, 2);
                    if (node.utf8 and !utf8.isValid(data[begin..end])) return error.InvalidArray;
                    try batch.bytes.appendSlice(allocator, data[begin..end]);
                    cost += end - begin;
                }
                if (batch.bytes.items.len > std.math.maxInt(u32)) return error.OffsetOverflow;
                batch.offsets.appendAssumeCapacity(@intCast(batch.bytes.items.len));
            }
        },
    }
    batch.len += count;
    batch.row_count += count;
    batch.value_count += count;
    batch.null_slots += nulls;
    batch.null_entries = batch.null_slots;
    return cost;
}
