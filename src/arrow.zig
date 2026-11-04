//! Arrow C Data exchange with independent array and schema releases, and the
//! Arrow C stream of record batches.
//!
//! Export moves Batch storage without copying payloads. Import copies borrowed
//! foreign buffers; callers must supply valid readable pointers and extents.
//! Allocators used by exports must outlive the foreign consumer's release.

const std = @import("std");
const batch_mod = @import("batch.zig");
const bits = @import("bits.zig");
const metadata = @import("metadata.zig");
const record_batch = @import("record_batch.zig");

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

/// C Stream status for an error: 5 (EIO) or 12 (ENOMEM), as the flat stream used.
fn streamStatus(err: anyerror) c_int {
    return if (err == error.OutOfMemory) 12 else 5;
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
    batch: batch_mod.Batch,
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
pub fn exportBatch(allocator: std.mem.Allocator, batch: *batch_mod.Batch, name: []const u8) Error!Export {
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
    const schema_owner = try allocator.create(SchemaOwner);
    errdefer allocator.destroy(schema_owner);
    const owned_name = try allocator.dupeZ(u8, name);
    errdefer allocator.free(owned_name);
    const owned_format = try allocator.dupeZ(u8, format);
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
pub fn importArray(allocator: std.mem.Allocator, array: *const Array, schema: *const Schema) Error!batch_mod.Batch {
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
    } else if (std.mem.eql(u8, format, "z") or std.mem.eql(u8, format, "u")) .byte_array else if (std.mem.startsWith(u8, format, "w:")) blk: {
        width = std.fmt.parseInt(u32, format[2..], 10) catch return error.UnsupportedType;
        if (width == 0) return error.UnsupportedType;
        break :blk .fixed_len_byte_array;
    } else return error.UnsupportedType;
    const count = std.math.cast(usize, array.length) orelse return error.OffsetOverflow;
    const offset = std.math.cast(usize, array.offset) orelse return error.OffsetOverflow;
    const end = std.math.add(usize, offset, count) catch return error.OffsetOverflow;
    if (end > std.math.maxInt(usize) - 8) return error.OffsetOverflow;
    const variable = physical == .byte_array;
    if (array.n_buffers != (if (variable) @as(i64, 3) else 2)) return error.InvalidArray;
    const buffers = array.buffers orelse return error.InvalidArray;
    var batch: batch_mod.Batch = .{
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
        @memset(batch.validity_bits.items, 0);
        bits.copy(batch.validity_bits.items, 0, bytes[0 .. (end + 7) / 8], offset, count);
        batch.null_slots = count - bits.count(batch.validity_bits.items, 0, count);
    } else if (array.null_count > 0) return error.InvalidArray;
    batch.null_count = batch.null_slots;
    if (array.null_count >= 0 and batch.null_count != array.null_count) return error.InvalidArray;
    if (variable) {
        if (end > (std.math.maxInt(usize) / 4) - 1) return error.OffsetOverflow;
        const raw: [*]const u8 = @ptrCast(buffers[1] orelse return error.InvalidArray);
        const start = std.mem.readInt(i32, raw[offset * 4 ..][0..4], .little);
        if (start < 0) return error.InvalidArray;
        try batch.offsets.resize(allocator, count + 1);
        var previous = start;
        for (batch.offsets.items, 0..) |*item, i| {
            const value = std.mem.readInt(i32, raw[(offset + i) * 4 ..][0..4], .little);
            if (value < previous) return error.InvalidArray;
            item.* = @intCast(value - start);
            previous = value;
        }
        const length: usize = @intCast(previous - start);
        if (length > 0) {
            const bytes: [*]const u8 = @ptrCast(buffers[2] orelse return error.InvalidArray);
            try batch.bytes.appendSlice(allocator, bytes[@intCast(start)..][0..length]);
        }
    } else if (physical == .boolean) {
        try batch.value_bytes.resize(allocator, (count + 7) / 8);
        @memset(batch.value_bytes.items, 0);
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

// --- Nested import ---

/// The Parquet shape of an Arrow struct schema, and the shredder that turns
/// struct rows into the leaf batches that `writer.Writer.appendLeaf` takes.
///
/// Top-level fields are the children of the schema's root struct. Leaves are
/// numbered in depth-first order, as the Parquet schema numbers them. Structs
/// become Parquet groups, lists (`+l`, `+L`) three-level lists, and maps
/// (`+m`) MAP groups with a non-null key. Accepted leaves: booleans; integers
/// of 8 to 64 bits; float16, float, and double; dates, times, and timestamps,
/// with or without a zone (a zone makes the timestamp UTC-adjusted); decimal128;
/// fixed-size binary; UTF-8 and binary with 32-bit or 64-bit offsets. Other
/// formats, including dictionary, view, and null arrays, fail with
/// `UnsupportedFormat`.
pub const Records = struct {
    arena: std.heap.ArenaAllocator,
    root: *Node,
    /// The Parquet schema in depth-first order, for `writer.Writer.initSchema`.
    nodes: []metadata.SchemaNode,
    /// The leaf columns of `nodes`, as `metadata.buildColumns` computes them.
    columns: []metadata.Column,
    /// The primitive node of each leaf.
    leaf_nodes: []*Node,

    /// Lengths of a leaf's buffers, to undo the rows of a record that does not fit.
    pub const Mark = struct {
        len: usize = 0,
        row_count: usize = 0,
        value_count: usize = 0,
        null_slots: usize = 0,
        def_levels: usize = 0,
        rep_levels: usize = 0,
        validity: usize = 0,
        value_bytes: usize = 0,
        offsets: usize = 0,
        bytes: usize = 0,
    };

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
        return .{ .arena = arena, .root = root, .nodes = schema_nodes, .columns = columns, .leaf_nodes = try builder.leaves.toOwnedSlice(gpa) };
    }

    pub fn deinit(records: *Records) void {
        records.arena.deinit();
        records.* = undefined;
    }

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
            if (child.length < array.offset + array.length) return error.InvalidArray;
        }
    }

    /// Shreds row `row` of the struct array `array` into the leaf batches, one
    /// root record. Returns the logical bytes the record adds, by the cost
    /// rule of `writer.BufferedWriter`: level bytes, value bytes, and one
    /// validity byte per nullable slot. A failed record may leave partial
    /// entries; undo them with `rollback`.
    pub fn shredRow(records: *const Records, allocator: std.mem.Allocator, leaves: []batch_mod.Batch, array: *const Array, row: usize) Error!usize {
        var context: Shred = .{ .allocator = allocator, .records = records, .leaves = leaves };
        try shredNode(&context, records.root, array, row, 0, 0);
        return context.cost;
    }

    /// Records the current lengths of every leaf in `marks`.
    pub fn mark(leaves: []const batch_mod.Batch, marks: []Mark) void {
        for (leaves, marks) |leaf, *value| value.* = .{
            .len = leaf.len,
            .row_count = leaf.row_count,
            .value_count = leaf.value_count,
            .null_slots = leaf.null_slots,
            .def_levels = leaf.def_levels.items.len,
            .rep_levels = leaf.rep_levels.items.len,
            .validity = leaf.validity_bits.items.len,
            .value_bytes = leaf.value_bytes.items.len,
            .offsets = leaf.offsets.items.len,
            .bytes = leaf.bytes.items.len,
        };
    }

    /// Restores every leaf to the lengths recorded by `mark`.
    pub fn rollback(leaves: []batch_mod.Batch, marks: []const Mark) void {
        for (leaves, marks) |*leaf, value| {
            leaf.len = value.len;
            leaf.row_count = value.row_count;
            leaf.value_count = value.value_count;
            leaf.null_slots = value.null_slots;
            leaf.null_count = value.null_slots;
            leaf.def_levels.shrinkRetainingCapacity(value.def_levels);
            leaf.rep_levels.shrinkRetainingCapacity(value.rep_levels);
            leaf.validity_bits.shrinkRetainingCapacity(value.validity);
            leaf.value_bytes.shrinkRetainingCapacity(value.value_bytes);
            leaf.offsets.shrinkRetainingCapacity(value.offsets);
            leaf.bytes.shrinkRetainingCapacity(value.bytes);
            maskTail(leaf.validity_bits.items, leaf.value_count);
            if (leaf.physical_type == .boolean) maskTail(leaf.value_bytes.items, leaf.value_count);
        }
    }
};

/// Clears the bits after the first `count` in a bitmap's last byte.
fn maskTail(bitmap: []u8, count: usize) void {
    const rest = count % 8;
    if (rest != 0 and count / 8 < bitmap.len) bitmap[count / 8] &= (@as(u8, 1) << @intCast(rest)) - 1;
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
};

const Node = struct {
    name: []const u8,
    kind: enum { primitive, structure, list, map },
    nullable: bool,
    children: []*Node = &.{},
    /// The leaves of this subtree are `first_leaf..leaf_end`.
    first_leaf: usize = 0,
    leaf_end: usize = 0,
    /// Repetition level of a list's or map's elements, which the parent's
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

/// The converted (legacy) type that matches a logical type, which readers that
/// predate logical types still look for. Arrow C++ writes both annotations.
fn convertedOf(logical: metadata.LogicalType) ?metadata.ConvertedType {
    return switch (logical) {
        .string => .utf8,
        .date => .date,
        .decimal => .decimal,
        .time => |time| switch (time.unit) {
            .millis => .time_millis,
            .micros => .time_micros,
            .nanos => null,
        },
        .timestamp => |time| switch (time.unit) {
            .millis => .timestamp_millis,
            .micros => .timestamp_micros,
            .nanos => null,
        },
        .integer => |value| switch (value.bit_width) {
            8 => if (value.signed) .int_8 else .uint_8,
            16 => if (value.signed) .int_16 else .uint_16,
            32 => if (value.signed) .int_32 else .uint_32,
            else => if (value.signed) .int_64 else .uint_64,
        },
        else => null,
    };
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
                result.converted_type = convertedOf(logical);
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
            const entries = node.children[0];
            try nodes.append(gpa, .{ .name = entries.name, .repetition = .repeated, .num_children = 2, .converted_type = .map_key_value });
            try exportNode(gpa, nodes, entries.children[0], .required);
            try exportNode(gpa, nodes, entries.children[1], repetitionOf(entries.children[1]));
        },
    }
}

/// State of one record's shredding: the leaves it writes and the bytes it adds.
const Shred = struct {
    allocator: std.mem.Allocator,
    records: *const Records,
    leaves: []batch_mod.Batch,
    cost: usize = 0,
};

/// A primitive value in an Arrow array: its node and its physical index.
const Source = struct {
    node: *const Node,
    array: *const Array,
    index: usize,
};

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

/// Appends one entry of a leaf, and its value slot when the entry has one.
/// `source` is null for an entry with no value.
fn appendEntry(ctx: *Shred, leaf: usize, def: u16, rep: u16, source: ?Source) Error!void {
    const column = ctx.records.columns[leaf];
    const batch = &ctx.leaves[leaf];
    const allocator = ctx.allocator;
    if (column.max_definition_level > 1 or column.max_repetition_level > 0) try batch.def_levels.append(allocator, def);
    if (column.max_repetition_level > 0) try batch.rep_levels.append(allocator, rep);
    batch.len += 1;
    if (rep == 0) batch.row_count += 1;
    ctx.cost += 2 * (@as(usize, @intFromBool(column.max_definition_level > 0)) + @intFromBool(column.max_repetition_level > 0));
    if (def < column.element_definition_level) return;
    const index = batch.value_count;
    const valid = source != null and def == column.max_definition_level;
    if (column.max_definition_level > 0) {
        if (index % 8 == 0) try batch.validity_bits.append(allocator, 0);
        bits.set(batch.validity_bits.items, index, valid);
        ctx.cost += 1;
    }
    const node = ctx.records.leaf_nodes[leaf];
    switch (node.store) {
        .boolean => {
            if (index % 8 == 0) try batch.value_bytes.append(allocator, 0);
            const bit = if (source) |value| valid and bitAt(try bufferOf(value.array, 1), value.index) else false;
            bits.set(batch.value_bytes.items, index, bit);
            ctx.cost += 1;
        },
        .var32, .var64 => {
            if (batch.offsets.items.len == 0) try batch.offsets.append(allocator, 0);
            if (valid) {
                const value = source.?;
                const offsets = try bufferOf(value.array, 1);
                const begin = try offsetAt(offsets, value.index, node.store == .var64);
                const end = try offsetAt(offsets, value.index + 1, node.store == .var64);
                if (end < begin) return error.InvalidArray;
                const data = try bufferOf(value.array, 2);
                if (node.utf8 and !std.unicode.utf8ValidateSlice(data[begin..end])) return error.InvalidArray;
                try batch.bytes.appendSlice(allocator, data[begin..end]);
                ctx.cost += 4 + (end - begin);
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
    batch.value_count += 1;
    if (!valid) {
        batch.null_slots += 1;
        batch.null_count = batch.null_slots;
    }
}

/// Copies one fixed-width value into `dst`, widening or re-encoding it.
fn copyFixed(node: *const Node, value: Source, dst: []u8) Error!void {
    const raw = try bufferOf(value.array, 1);
    switch (node.store) {
        .fixed => @memcpy(dst, raw[value.index * node.width ..][0..node.width]),
        .widen_i8 => std.mem.writeInt(i32, dst[0..4], @as(i8, @bitCast(raw[value.index])), .little),
        .widen_u8 => std.mem.writeInt(i32, dst[0..4], raw[value.index], .little),
        .widen_i16 => std.mem.writeInt(i32, dst[0..4], std.mem.readInt(i16, raw[value.index * 2 ..][0..2], .little), .little),
        .widen_u16 => std.mem.writeInt(i32, dst[0..4], std.mem.readInt(u16, raw[value.index * 2 ..][0..2], .little), .little),
        .decimal => {
            const source = raw[value.index * 16 ..][0..16];
            const n = node.width;
            const sign: u8 = if (source[n - 1] & 0x80 != 0) 0xFF else 0;
            for (source[n..]) |byte| if (byte != sign) return error.DecimalOutOfRange;
            for (0..n) |i| dst[i] = source[n - 1 - i];
        },
        else => unreachable,
    }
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
    const value: i64 = if (wide) std.mem.readInt(i64, offsets[index * 8 ..][0..8], .little) else std.mem.readInt(i32, offsets[index * 4 ..][0..4], .little);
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
