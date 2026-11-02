//! Reconstructs aligned Arrow records from physical leaf batches and levels.
//! Array and schema trees own independent storage through their final release.

const std = @import("std");
const arrow = @import("arrow.zig");
const batch_mod = @import("batch.zig");
const bits = @import("bits.zig");
const logical = @import("logical.zig");
const metadata = @import("metadata.zig");
const reader_mod = @import("reader.zig");

pub const Error = reader_mod.ReadError || arrow.Error || error{ InvalidSchema, UnsupportedLogicalType, TimestampOutOfRange, DecimalOutOfRange };

const Owner = struct {
    allocator: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    references: usize = 0,

    fn init(allocator: std.mem.Allocator) Error!*Owner {
        const owner = try allocator.create(Owner);
        owner.* = .{ .allocator = allocator, .arena = .init(allocator) };
        return owner;
    }

    fn destroy(owner: *Owner) void {
        const allocator = owner.allocator;
        owner.arena.deinit();
        allocator.destroy(owner);
    }

    fn release(owner: *Owner) void {
        owner.references -= 1;
        if (owner.references == 0) owner.destroy();
    }
};

const Node = struct {
    name: []const u8,
    format: []const u8,
    nullable: bool,
    definition: u16,
    repetition: u16,
    first_leaf: usize,
    leaf_end: usize,
    kind: enum { primitive, structure, list, map },
    children: []*Node = &.{},
    width: usize = 0,
    len: usize = 0,
    nulls: usize = 0,
    validity: std.ArrayList(u8) = .empty,
    values: std.ArrayList(u8) = .empty,
    offsets: std.ArrayList(i32) = .empty,
};

const Leaf = struct {
    batch: batch_mod.Batch = .{},
    entry: usize = 0,
    slot: usize = 0,

    fn definition(leaf: *const Leaf) Error!u16 {
        if (leaf.entry >= leaf.batch.len) return error.InvalidMetadata;
        return if (leaf.batch.definitionLevels()) |levels| levels[leaf.entry] else if (leaf.batch.max_definition_level == 0) 0 else @intFromBool(!leaf.batch.isNull(leaf.slot));
    }

    fn advance(leaf: *Leaf) Error!void {
        if (try leaf.definition() >= leaf.batch.element_definition_level) leaf.slot += 1;
        leaf.entry += 1;
    }
};

/// Reads one complete row group as an Arrow struct array. Standard structs,
/// three-level lists, and maps are reconstructed; unsupported annotations fail.
/// The returned descriptors outlive the reader and release independently.
/// The allocator and its state must outlive every returned descriptor.
pub fn readRowGroup(allocator: std.mem.Allocator, reader: *reader_mod.Reader, group: usize) Error!arrow.Export {
    return readSelected(allocator, reader, group, null);
}

/// Selects top-level fields in the requested order. Indices must be distinct.
/// Only the selected fields' physical leaves are decoded. Schema annotations
/// are validated before projection, including annotations on excluded fields.
pub fn readRowGroupColumns(allocator: std.mem.Allocator, reader: *reader_mod.Reader, group: usize, columns: []const usize) Error!arrow.Export {
    return readSelected(allocator, reader, group, columns);
}

fn readSelected(allocator: std.mem.Allocator, reader: *reader_mod.Reader, group: usize, selection: ?[]const usize) Error!arrow.Export {
    if (group >= reader.metadata.row_groups.len) return error.RowGroupOutOfRange;
    const owner = try Owner.init(allocator);
    errdefer owner.destroy();
    const arena = owner.arena.allocator();
    var index: usize = 0;
    var column: usize = 0;
    const root = try parseNode(arena, reader.metadata.schema, &index, &column, 0, 0, true);
    if (index != reader.metadata.schema.len or column != reader.metadata.columns.len) return error.InvalidSchema;
    if (selection) |selected| {
        const children = try arena.alloc(*Node, selected.len);
        for (selected, 0..) |field, i| {
            if (field >= root.children.len) return error.ColumnOutOfRange;
            for (selected[0..i]) |previous| if (previous == field) return error.InvalidSchema;
            children[i] = root.children[field];
        }
        root.children = children;
        root.first_leaf = if (children.len == 0) 0 else children[0].first_leaf;
        if (children.len == 0) root.leaf_end = 0;
    }
    const leaves = try allocator.alloc(Leaf, column);
    @memset(leaves, .{});
    defer {
        for (leaves) |*leaf| leaf.batch.deinit(allocator);
        allocator.free(leaves);
    }
    for (root.children) |child| for (child.first_leaf..child.leaf_end) |leaf| {
        leaves[leaf].batch = try reader.readColumn(allocator, group, leaf, .{});
    };
    const rows = std.math.cast(usize, reader.metadata.row_groups[group].num_rows) orelse return error.OffsetOverflow;
    for (0..rows) |_| try visit(arena, root, leaves);
    for (leaves) |leaf| if (leaf.entry != leaf.batch.len or leaf.slot != leaf.batch.value_count) return error.InvalidMetadata;
    const schema_owner = try Owner.init(allocator);
    errdefer schema_owner.destroy();
    const schema = try exportSchema(schema_owner, root);
    const array = try exportArray(owner, root);
    return .{ .array = array, .schema = schema };
}

fn parseNode(allocator: std.mem.Allocator, schema: []const metadata.SchemaNode, index: *usize, column: *usize, parent_def: u16, parent_rep: u16, root: bool) Error!*Node {
    if (index.* >= schema.len) return error.InvalidSchema;
    const source = schema[index.*];
    if (std.mem.indexOfScalar(u8, source.name, 0) != null) return error.InvalidArray;
    index.* += 1;
    const nullable = !root and source.repetition == .optional;
    const repeated = !root and source.repetition == .repeated;
    const definition = parent_def + @as(u16, @intFromBool(nullable or repeated));
    const repetition = parent_rep + @as(u16, @intFromBool(repeated));
    const node = try allocator.create(Node);
    node.* = .{ .name = source.name, .format = "", .nullable = nullable, .definition = definition, .repetition = repetition, .first_leaf = column.*, .leaf_end = column.*, .kind = .primitive };
    if (source.isGroup()) {
        const annotation = source.logical_type;
        const list = if (annotation) |a| a == .list else source.converted_type == .list;
        const map = if (annotation) |a| a == .map else source.converted_type == .map;
        node.kind = if (list) .list else if (map) .map else .structure;
        node.format = if (list) "+l" else if (map) "+m" else "+s";
        if (annotation != null and !list and !map) return error.UnsupportedLogicalType;
        if (list or map) {
            if (source.num_children != 1 or index.* >= schema.len) return error.UnsupportedNesting;
            const wrapper = schema[index.*];
            if (wrapper.repetition != .repeated or !wrapper.isGroup() or wrapper.num_children != (if (map) @as(u32, 2) else 1)) return error.UnsupportedNesting;
            node.children = try allocator.alloc(*Node, 1);
            if (list) {
                index.* += 1;
                node.children[0] = try parseNode(allocator, schema, index, column, definition + 1, repetition + 1, false);
            } else {
                node.children[0] = try parseNode(allocator, schema, index, column, definition, repetition, false);
                if (node.children[0].children[0].nullable) return error.InvalidSchema;
                node.children[0].name = "entries";
                node.children[0].children[0].name = "key";
                node.children[0].children[1].name = "value";
            }
            try node.offsets.append(allocator, 0);
        } else {
            node.children = try allocator.alloc(*Node, source.num_children);
            for (node.children) |*child| child.* = try parseNode(allocator, schema, index, column, definition, repetition, false);
        }
    } else {
        try primitiveFormat(allocator, source, node);
        column.* += 1;
        if (node.width == 0 and !std.mem.eql(u8, node.format, "b")) try node.offsets.append(allocator, 0);
    }
    node.leaf_end = column.*;
    return node;
}

fn primitiveFormat(allocator: std.mem.Allocator, source: metadata.SchemaNode, node: *Node) Error!void {
    const physical = source.physical_type orelse return error.InvalidSchema;
    node.width = switch (physical) {
        .boolean, .byte_array => 0,
        .int32, .float => 4,
        .int64, .double => 8,
        .int96 => 8,
        .fixed_len_byte_array => std.math.cast(usize, source.type_length orelse return error.InvalidSchema) orelse return error.InvalidSchema,
        else => return error.UnsupportedType,
    };
    node.format = switch (physical) {
        .boolean => "b",
        .int32 => "i",
        .int64 => "l",
        .float => "f",
        .double => "g",
        .int96 => "tsn:",
        .byte_array => "z",
        .fixed_len_byte_array => try std.fmt.allocPrint(allocator, "w:{d}", .{node.width}),
        else => return error.UnsupportedType,
    };
    var annotation = source.logical_type;
    if (annotation == null) if (source.converted_type) |converted| {
        annotation = switch (converted) {
            .utf8 => .string,
            .date => .date,
            .decimal => .{ .decimal = .{ .precision = source.precision orelse return error.InvalidSchema, .scale = source.scale orelse return error.InvalidSchema } },
            .uint_8, .uint_16, .uint_32, .uint_64 => .{ .integer = .{ .bit_width = @as(u8, 8) << @intCast(@intFromEnum(converted) - @intFromEnum(metadata.ConvertedType.uint_8)), .signed = false } },
            .int_8, .int_16, .int_32, .int_64 => .{ .integer = .{ .bit_width = @as(u8, 8) << @intCast(@intFromEnum(converted) - @intFromEnum(metadata.ConvertedType.int_8)), .signed = true } },
            .time_millis => .{ .time = .{ .unit = .millis, .adjusted_to_utc = true } },
            .time_micros => .{ .time = .{ .unit = .micros, .adjusted_to_utc = true } },
            .timestamp_millis => .{ .timestamp = .{ .unit = .millis, .adjusted_to_utc = true } },
            .timestamp_micros => .{ .timestamp = .{ .unit = .micros, .adjusted_to_utc = true } },
            else => return error.UnsupportedLogicalType,
        };
    };
    if (annotation) |value| switch (value) {
        .string => {
            if (physical != .byte_array) return error.InvalidSchema;
            node.format = "u";
        },
        .integer => |integer| {
            if (physical != (if (integer.bit_width == 64) metadata.PhysicalType.int64 else .int32)) return error.InvalidSchema;
            node.width = integer.bit_width / 8;
            node.format = switch (integer.bit_width) {
                8 => if (integer.signed) "c" else "C",
                16 => if (integer.signed) "s" else "S",
                32 => if (integer.signed) "i" else "I",
                64 => if (integer.signed) "l" else "L",
                else => return error.InvalidSchema,
            };
        },
        .date => {
            if (physical != .int32) return error.InvalidSchema;
            node.format = "tdD";
        },
        .time => |time| {
            if (physical != (if (time.unit == .millis) metadata.PhysicalType.int32 else .int64)) return error.InvalidSchema;
            node.format = switch (time.unit) {
                .millis => "ttm",
                .micros => "ttu",
                .nanos => "ttn",
            };
        },
        .timestamp => |time| {
            if (physical != .int64) return error.InvalidSchema;
            node.format = try std.fmt.allocPrint(allocator, "ts{c}:{s}", .{ @as(u8, switch (time.unit) {
                .millis => 'm',
                .micros => 'u',
                .nanos => 'n',
            }), if (time.adjusted_to_utc) "UTC" else "" });
        },
        .decimal => |decimal| {
            if (decimal.precision < 1 or decimal.precision > 38 or decimal.scale < 0 or decimal.scale > decimal.precision) return error.UnsupportedLogicalType;
            if (physical != .int32 and physical != .int64 and physical != .byte_array and physical != .fixed_len_byte_array) return error.InvalidSchema;
            node.width = 16;
            node.format = try std.fmt.allocPrint(allocator, "d:{d},{d}", .{ decimal.precision, decimal.scale });
        },
        .float16 => {
            if (physical != .fixed_len_byte_array or node.width != 2) return error.InvalidSchema;
            node.format = "e";
        },
        else => return error.UnsupportedLogicalType,
    };
}

fn appendValidity(allocator: std.mem.Allocator, node: *Node, valid: bool) Error!void {
    if (node.len >= std.math.maxInt(i32)) return error.OffsetOverflow;
    if (node.len % 8 == 0) try node.validity.append(allocator, 0);
    bits.set(node.validity.items, node.len, valid);
    node.len += 1;
    node.nulls += @intFromBool(!valid);
}

fn appendNull(allocator: std.mem.Allocator, node: *Node) Error!void {
    try appendValidity(allocator, node, false);
    switch (node.kind) {
        .structure => for (node.children) |child| try appendNull(allocator, child),
        .list, .map => try node.offsets.append(allocator, @intCast(node.children[0].len)),
        .primitive => if (std.mem.eql(u8, node.format, "b")) {
            if ((node.len - 1) % 8 == 0) try node.values.append(allocator, 0);
        } else if (node.width == 0) {
            try node.offsets.append(allocator, @intCast(node.values.items.len));
        } else try node.values.appendNTimes(allocator, 0, node.width),
    }
}

fn visit(allocator: std.mem.Allocator, node: *Node, leaves: []Leaf) Error!void {
    if (node.first_leaf == node.leaf_end) {
        try appendValidity(allocator, node, true);
        return;
    }
    const first = &leaves[node.first_leaf];
    const definition = try first.definition();
    if (definition < node.definition) {
        if (!node.nullable) return error.InvalidMetadata;
        try appendNull(allocator, node);
        for (leaves[node.first_leaf..node.leaf_end]) |*leaf| {
            if (try leaf.definition() >= node.definition) return error.InvalidMetadata;
            try leaf.advance();
        }
        return;
    }
    try appendValidity(allocator, node, true);
    switch (node.kind) {
        .structure => for (node.children) |child| try visit(allocator, child, leaves),
        .list, .map => {
            if (definition == node.definition) {
                for (leaves[node.first_leaf..node.leaf_end]) |*leaf| {
                    if (try leaf.definition() != definition) return error.InvalidMetadata;
                    try leaf.advance();
                }
            } else while (true) {
                try visit(allocator, node.children[0], leaves);
                if (first.entry == first.batch.len or first.batch.rep_levels.items[first.entry] <= node.repetition) break;
            }
            try node.offsets.append(allocator, std.math.cast(i32, node.children[0].len) orelse return error.OffsetOverflow);
        },
        .primitive => {
            try appendValue(allocator, node, &first.batch, first.slot);
            try first.advance();
        },
    }
}

fn appendValue(allocator: std.mem.Allocator, node: *Node, batch: *const batch_mod.Batch, slot: usize) Error!void {
    if (std.mem.eql(u8, node.format, "b")) {
        if ((node.len - 1) % 8 == 0) try node.values.append(allocator, 0);
        bits.set(node.values.items, node.len - 1, batch.boolean(slot));
    } else if (node.width == 0) {
        const value = batch.byteArray(slot);
        if (std.mem.eql(u8, node.format, "u") and !std.unicode.utf8ValidateSlice(value)) return error.InvalidArray;
        if (value.len > std.math.maxInt(i32) - node.values.items.len) return error.OffsetOverflow;
        try node.values.appendSlice(allocator, value);
        try node.offsets.append(allocator, @intCast(node.values.items.len));
    } else {
        var converted: [16]u8 = undefined;
        const bytes: []const u8 = if (std.mem.startsWith(u8, node.format, "d:")) blk: {
            const value: i128 = switch (batch.physical_type) {
                .int32 => (batch.values(i32) catch unreachable)[slot],
                .int64 => (batch.values(i64) catch unreachable)[slot],
                else => try logical.decimalToI128(batch.byteArray(slot)),
            };
            std.mem.writeInt(i128, &converted, value, .little);
            break :blk &converted;
        } else if (batch.physical_type == .int96) blk: {
            const value = try logical.int96ToUnixNanos((batch.values([12]u8) catch unreachable)[slot]);
            std.mem.writeInt(i64, converted[0..8], value, .little);
            break :blk converted[0..8];
        } else if (node.width < 4 and batch.physical_type == .int32) blk: {
            const value = (batch.values(i32) catch unreachable)[slot];
            switch (node.format[0]) {
                'c' => _ = std.math.cast(i8, value) orelse return error.InvalidArray,
                'C' => _ = std.math.cast(u8, value) orelse return error.InvalidArray,
                's' => _ = std.math.cast(i16, value) orelse return error.InvalidArray,
                'S' => _ = std.math.cast(u16, value) orelse return error.InvalidArray,
                else => return error.UnsupportedLogicalType,
            }
            break :blk batch.value_bytes.items[slot * 4 ..][0..node.width];
        } else batch.value_bytes.items[slot * node.width ..][0..node.width];
        try node.values.appendSlice(allocator, bytes);
    }
}

fn exportSchema(owner: *Owner, node: *const Node) Error!arrow.Schema {
    const allocator = owner.arena.allocator();
    const children = try allocator.alloc(*arrow.Schema, node.children.len);
    for (children, node.children) |*child, source| {
        child.* = try allocator.create(arrow.Schema);
        child.*.* = try exportSchema(owner, source);
    }
    owner.references += 1;
    return .{ .format = (try allocator.dupeZ(u8, node.format)).ptr, .name = (try allocator.dupeZ(u8, node.name)).ptr, .flags = if (node.nullable) 2 else 0, .n_children = @intCast(children.len), .children = children.ptr, .release = releaseSchema, .private_data = owner };
}

fn exportArray(owner: *Owner, node: *const Node) Error!arrow.Array {
    const allocator = owner.arena.allocator();
    const children = try allocator.alloc(*arrow.Array, node.children.len);
    for (children, node.children) |*child, source| {
        child.* = try allocator.create(arrow.Array);
        child.*.* = try exportArray(owner, source);
    }
    const n: usize = switch (node.kind) {
        .structure => 1,
        .list, .map => 2,
        .primitive => if (node.width == 0 and !std.mem.eql(u8, node.format, "b")) 3 else 2,
    };
    const buffers = try allocator.alloc(?*const anyopaque, n);
    buffers[0] = if (node.nulls == 0) null else node.validity.items.ptr;
    if (n > 1) buffers[1] = if (node.offsets.items.len > 0) @ptrCast(node.offsets.items.ptr) else node.values.items.ptr;
    if (n == 3) buffers[2] = node.values.items.ptr;
    owner.references += 1;
    return .{ .length = @intCast(node.len), .null_count = @intCast(node.nulls), .n_buffers = @intCast(n), .buffers = buffers.ptr, .n_children = @intCast(children.len), .children = children.ptr, .release = releaseArray, .private_data = owner };
}

fn releaseArray(array: *arrow.Array) callconv(.c) void {
    const owner: *Owner = @ptrCast(@alignCast(array.private_data.?));
    if (array.children) |children| for (children[0..@intCast(array.n_children)]) |child| {
        if (child.release) |release| release(child);
    };
    array.release = null;
    array.private_data = null;
    owner.release();
}

fn releaseSchema(schema: *arrow.Schema) callconv(.c) void {
    const owner: *Owner = @ptrCast(@alignCast(schema.private_data.?));
    if (schema.children) |children| for (children[0..@intCast(schema.n_children)]) |child| {
        if (child.release) |release| release(child);
    };
    schema.release = null;
    schema.private_data = null;
    owner.release();
}
