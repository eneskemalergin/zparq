//! Primitive Arrow C Data exchange with independent array and schema releases.
//!
//! Export moves Batch storage without copying payloads. Import copies borrowed
//! foreign buffers; callers must supply valid readable pointers and extents.
//! Allocators used by exports must outlive the foreign consumer's release.

const std = @import("std");
const batch_mod = @import("batch.zig");
const bits = @import("bits.zig");
const metadata = @import("metadata.zig");
const stream_mod = @import("stream.zig");
const reader_mod = @import("reader.zig");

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

const StreamOwner = struct {
    allocator: std.mem.Allocator,
    cursor: stream_mod.ColumnCursor,
    last_error: ?[*:0]const u8 = null,
};

/// Exports one flat primitive leaf as independently owned Arrow batches.
/// Reader and allocator outlive the stream; allocator also outlives every
/// returned array/schema. Calls on one stream must be serialized by its caller.
pub fn exportStream(allocator: std.mem.Allocator, reader: *const reader_mod.Reader, group: usize, column: usize, options: stream_mod.Options) (Error || stream_mod.Error)!Stream {
    var cursor = try stream_mod.ColumnCursor.init(reader, group, column, options);
    errdefer cursor.deinit();
    if (cursor.column.max_definition_level > 1) return error.UnsupportedNesting;
    var empty: batch_mod.Batch = .{ .physical_type = cursor.column.physical_type, .type_length = if (cursor.column.physical_type == .fixed_len_byte_array) @intCast(cursor.column.type_length) else 0 };
    var check = try exportBatch(allocator, &empty, "");
    check.deinit();
    const owner = try allocator.create(StreamOwner);
    owner.* = .{ .allocator = allocator, .cursor = cursor };
    return .{ .get_schema = streamSchema, .get_next = streamNext, .get_last_error = streamError, .release = releaseStream, .private_data = owner };
}

fn streamOwner(stream: *Stream) *StreamOwner {
    return @ptrCast(@alignCast(stream.private_data.?));
}

fn streamSchema(stream: *Stream, schema: *Schema) callconv(.c) c_int {
    schema.* = .{};
    const owner = streamOwner(stream);
    const column = owner.cursor.column;
    var batch: batch_mod.Batch = .{ .physical_type = column.physical_type, .type_length = if (column.physical_type == .fixed_len_byte_array) @intCast(column.type_length) else 0 };
    var exported = exportBatch(owner.allocator, &batch, column.path[column.path.len - 1]) catch |err| {
        owner.last_error = @errorName(err).ptr;
        return 12;
    };
    schema.* = exported.schema;
    exported.array.release.?(&exported.array);
    owner.last_error = null;
    return 0;
}

fn streamNext(stream: *Stream, array: *Array) callconv(.c) c_int {
    array.* = .{};
    const owner = streamOwner(stream);
    const view = owner.cursor.next() catch |err| {
        owner.last_error = @errorName(err).ptr;
        return 5;
    } orelse {
        owner.last_error = null;
        return 0;
    };
    var batch = view.copy(owner.allocator) catch |err| {
        owner.cursor.failed = true;
        owner.last_error = @errorName(err).ptr;
        return 12;
    };
    defer batch.deinit(owner.allocator);
    var exported = exportBatch(owner.allocator, &batch, "") catch |err| {
        owner.cursor.failed = true;
        owner.last_error = @errorName(err).ptr;
        return 12;
    };
    array.* = exported.array;
    exported.schema.release.?(&exported.schema);
    owner.last_error = null;
    return 0;
}

fn streamError(stream: *Stream) callconv(.c) ?[*:0]const u8 {
    return streamOwner(stream).last_error;
}

fn releaseStream(stream: *Stream) callconv(.c) void {
    const owner = streamOwner(stream);
    const allocator = owner.allocator;
    owner.cursor.deinit();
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

pub const Error = error{ UnsupportedType, UnsupportedNesting, DenseLayout, InvalidArray, OutOfMemory, OffsetOverflow };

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
