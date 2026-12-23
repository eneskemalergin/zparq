//! Arrow's C Data and C Stream interfaces: batches and streams handed out, arrays taken in, and the
//! rows of a struct array shredded into the leaves of a Parquet schema.
//!
//! An exported array and its schema own their storage until each is released, in any order, and the
//! allocator has to outlive both. An array of another producer is borrowed for one call. Its caller
//! vouches that the pointers are valid for the lengths that it states. The lengths, offsets, and
//! values are checked, and fail with `InvalidArray`.
//!
//! `Records` is the Parquet shape of an Arrow struct, and the `Shredder` takes the rows of one for
//! the `RecordWriter`. It checks all the rows of an array first, and then reads them without
//! checks. Every `pub` name that `root.zig` leaves out is internal.

const std = @import("std");
const builtin = @import("builtin");

const bits = @import("bits.zig");
const encodings = @import("encodings.zig");
const metadata = @import("metadata.zig");
const reader = @import("reader.zig");
const records_mod = @import("records.zig");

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

pub const Export = struct {
    array: Array,
    schema: Schema,

    pub fn deinit(value: *Export) void {
        release(&value.array);
        release(&value.schema);
    }
};

pub const Error = error{ UnsupportedType, UnsupportedNesting, DenseLayout, InvalidArray, InvalidSchema, DecimalOutOfRange, OutOfMemory, OffsetOverflow };

// --- Release ---

pub fn release(descriptor: anytype) void {
    if (descriptor.release) |free| free(descriptor);
}

pub fn releaseWith(comptime Descriptor: type, comptime Owner: type) *const fn (*Descriptor) callconv(.c) void {
    return &struct {
        fn call(descriptor: *Descriptor) callconv(.c) void {
            const owner: *Owner = @ptrCast(@alignCast(descriptor.private_data.?));
            if (descriptor.children) |children| for (children[0..@intCast(descriptor.n_children)]) |child| release(child);
            if (descriptor.dictionary) |dictionary| release(dictionary);
            descriptor.release = null;
            descriptor.private_data = null;
            owner.release();
        }
    }.call;
}

pub const SchemaOwner = struct {
    allocator: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    references: usize = 0,

    pub fn create(allocator: std.mem.Allocator) error{OutOfMemory}!*SchemaOwner {
        const owner = try allocator.create(SchemaOwner);
        owner.* = .{ .allocator = allocator, .arena = .init(allocator) };
        return owner;
    }

    pub fn destroy(owner: *SchemaOwner) void {
        const allocator = owner.allocator;
        owner.arena.deinit();
        allocator.destroy(owner);
    }

    pub fn release(owner: *SchemaOwner) void {
        owner.references -= 1;
        if (owner.references == 0) owner.destroy();
    }

    pub fn add(owner: *SchemaOwner, format: []const u8, name: []const u8) error{OutOfMemory}!Schema {
        const arena = owner.arena.allocator();
        const result: Schema = .{ .format = (try arena.dupeSentinel(u8, format, 0)).ptr, .name = (try arena.dupeSentinel(u8, name, 0)).ptr, .release = releaseWith(Schema, SchemaOwner), .private_data = owner };
        owner.references += 1;
        return result;
    }
};

// --- Streams ---

pub fn exportRecordStream(records: records_mod.RecordBatchReader) error{OutOfMemory}!Stream {
    return exportSource(records.allocator, records);
}

pub fn exportSource(allocator: std.mem.Allocator, source: anytype) error{OutOfMemory}!Stream {
    const Owner = struct {
        const Self = @This();

        allocator: std.mem.Allocator,
        source: @TypeOf(source),
        last_error: ?[*:0]const u8 = null,

        fn of(stream: *Stream) *Self {
            return @ptrCast(@alignCast(stream.private_data.?));
        }

        fn getSchema(stream: *Stream, out: *Schema) callconv(.c) c_int {
            out.* = .{};
            of(stream).last_error = null;
            out.* = of(stream).source.arrowSchema() catch |err| return of(stream).fail(err);
            return 0;
        }

        fn getNext(stream: *Stream, out: *Array) callconv(.c) c_int {
            out.* = .{};
            of(stream).last_error = null;
            out.* = (of(stream).source.nextArray() catch |err| return of(stream).fail(err)) orelse return 0;
            return 0;
        }

        fn fail(owner: *Self, err: anyerror) c_int {
            owner.last_error = @errorName(err).ptr;
            return if (err == error.OutOfMemory) out_of_memory else io_error;
        }

        fn getLastError(stream: *Stream) callconv(.c) ?[*:0]const u8 {
            return of(stream).last_error;
        }

        fn releaseStream(stream: *Stream) callconv(.c) void {
            const owner = of(stream);
            const gpa = owner.allocator;
            owner.source.deinit();
            gpa.destroy(owner);
            stream.release = null;
            stream.private_data = null;
        }
    };
    const owner = try allocator.create(Owner);
    owner.* = .{ .allocator = allocator, .source = source };
    return .{ .get_schema = Owner.getSchema, .get_next = Owner.getNext, .get_last_error = Owner.getLastError, .release = Owner.releaseStream, .private_data = owner };
}

const out_of_memory = 12;
const io_error = 5;

const StreamError = error{ OutOfMemory, StreamFailed };

pub fn schemaOf(stream: *Stream) StreamError!Schema {
    var schema: Schema = .{};
    try checkStatus((stream.get_schema orelse return error.StreamFailed)(stream, &schema));
    return schema;
}

pub fn nextOf(stream: *Stream) StreamError!?Array {
    var array: Array = .{};
    try checkStatus((stream.get_next orelse return error.StreamFailed)(stream, &array));
    return if (array.release == null) null else array;
}

fn checkStatus(status: c_int) StreamError!void {
    if (status != 0) return if (status == out_of_memory) error.OutOfMemory else error.StreamFailed;
}

// --- Column chunks ---

const ArrayOwner = struct {
    allocator: std.mem.Allocator,
    batch: reader.ColumnChunk,
    buffers: [3]?*const anyopaque,

    pub fn release(owner: *ArrayOwner) void {
        const allocator = owner.allocator;
        owner.batch.deinit(allocator);
        allocator.destroy(owner);
    }
};

pub fn exportBatch(allocator: std.mem.Allocator, batch: *reader.ColumnChunk, name: []const u8) Error!Export {
    if (std.mem.indexOfScalar(u8, name, 0) != null) return error.InvalidArray;
    if (batch.physical_type == .fixed_len_byte_array and batch.type_length == 0) return error.InvalidArray;
    if (batch.layout != .spaced) return error.DenseLayout;
    if (batch.max_repetition_level != 0 or batch.max_definition_level > 1) return error.UnsupportedNesting;
    if (batch.value_count > std.math.maxInt(i64) or batch.bytes.items.len > std.math.maxInt(i32)) return error.OffsetOverflow;
    var fixed_format: [32]u8 = undefined;
    const format: []const u8 = switch (batch.physical_type) {
        .boolean => "b",
        .int32 => "i",
        .int64 => "l",
        .float => "f",
        .double => "g",
        .byte_array => "z",
        .fixed_len_byte_array => std.fmt.bufPrint(&fixed_format, "w:{d}", .{batch.type_length}) catch unreachable,
        else => return error.UnsupportedType,
    };
    if (batch.borrowed_values) |borrowed| {
        try batch.value_bytes.appendSlice(allocator, borrowed);
        batch.borrowed_values = null;
    }
    const schemas = try SchemaOwner.create(allocator);
    errdefer schemas.destroy();
    var schema = try schemas.add(format, name);
    schema.flags = 2;
    const owner = try allocator.create(ArrayOwner);
    const variable = batch.physical_type == .byte_array;
    owner.* = .{ .allocator = allocator, .batch = batch.*, .buffers = .{
        if (batch.validity()) |validity| validity.ptr else null,
        if (variable) @ptrCast(batch.offsets.items.ptr) else batch.value_bytes.items.ptr,
        batch.bytes.items.ptr,
    } };
    const array: Array = .{
        .length = @intCast(batch.value_count),
        .null_count = @intCast(batch.null_slots),
        .n_buffers = if (variable) 3 else 2,
        .buffers = &owner.buffers,
        .release = releaseWith(Array, ArrayOwner),
        .private_data = owner,
    };
    batch.* = .{};
    return .{ .array = array, .schema = schema };
}

pub fn importArray(allocator: std.mem.Allocator, array: *const Array, schema: *const Schema) Error!reader.ColumnChunk {
    if (array.release == null or schema.release == null or array.length < 0 or array.null_count < -1 or array.null_count > array.length) return error.InvalidArray;
    if (array.n_children != 0 or schema.n_children != 0 or array.dictionary != null or schema.dictionary != null) return error.UnsupportedNesting;
    const values = try primitive(try formatOf(schema));
    const keeps_type = switch (values.store) {
        .boolean, .var32, .var64, .view => true,
        .fixed => if (values.logical) |logical| logical == .integer else true,
        else => false,
    };
    if (!keeps_type) return error.UnsupportedType;
    const node: Node = .{ .nullable = true, .store = values.store, .width = values.width };
    const count = std.math.cast(usize, array.length) orelse return error.OffsetOverflow;
    try checkUsed(&node, array, 0, count);
    var converted: Converted = .{};
    defer converted.deinit(allocator);
    const rows: reader.FlatRows = if (count > 0) try rowsOf(&node, allocator, &converted, try runOf(&node, array, 0, count)) else .{ .len = 0, .values = if (values.width == 0) .{ .bytes = .{ .offsets = &.{0}, .data = &.{} } } else .{ .fixed = &.{} } };
    if (array.null_count >= 0 and rows.nulls != array.null_count) return error.InvalidArray;
    return rows.copy(allocator, values.physical, if (values.physical == .fixed_len_byte_array) @intCast(values.width) else 0);
}

pub const view_bytes = 16;
pub const view_inline_max = 12;

pub fn fillViews(views: []u8, offsets: []const i32, data: []const u8) void {
    std.debug.assert(offsets.len >= 1 and views.len == (offsets.len - 1) * view_bytes);
    for (0..offsets.len - 1) |i| {
        const value = data[@intCast(offsets[i])..@intCast(offsets[i + 1])];
        const view = views[i * view_bytes ..][0..view_bytes];
        std.mem.writeInt(i32, view[0..4], @intCast(value.len), .little);
        if (value.len <= view_inline_max) {
            @memset(view[4..], 0);
            @memcpy(view[4..][0..value.len], value);
        } else {
            @memcpy(view[4..8], value[0..4]);
            std.mem.writeInt(i32, view[8..12], 0, .little);
            std.mem.writeInt(i32, view[12..16], offsets[i], .little);
        }
    }
}

// --- The Parquet shape of an Arrow struct ---

pub const Records = struct {
    arena: std.heap.ArenaAllocator,
    root: *const Node,
    schema: []const metadata.SchemaNode,
    columns: []const metadata.Column,
    leaves: []const *const Node,
    flat_row_bytes: usize = 0,

    pub fn init(allocator: std.mem.Allocator, schema: *const Schema) Error!Records {
        var arena = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();
        const gpa = arena.allocator();
        if (!std.mem.eql(u8, try formatOf(schema), "+s")) return error.InvalidSchema;
        var builder: Builder = .{ .arena = gpa };
        try builder.schema.append(gpa, .{ .name = "schema" });
        const root = try gpa.create(Node);
        root.* = .{ .kind = .structure };
        try builder.children(root, schema, 0, 0);
        const columns = metadata.buildColumns(gpa, builder.schema.items, metadata.max_nesting) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else error.InvalidSchema;
        if (columns.len != builder.leaves.items.len) return error.InvalidSchema;
        var records: Records = .{ .arena = arena, .root = root, .schema = builder.schema.items, .columns = columns, .leaves = builder.leaves.items };
        for (records.leaves) |leaf| if (!leaf.nested) {
            records.flat_row_bytes += leaf.slotBytes() + if (leaf.def > 0) @as(usize, 3) else 0;
        };
        return records;
    }

    pub fn deinit(records: *Records) void {
        records.arena.deinit();
        records.* = undefined;
    }

    pub fn sameShape(records: *const Records, other: *const Records) bool {
        if (records.schema.len != other.schema.len) return false;
        for (records.schema, other.schema) |a, b| {
            if (!std.mem.eql(u8, a.name, b.name) or a.physical_type != b.physical_type or a.type_length != b.type_length or a.repetition != b.repetition or a.num_children != b.num_children) return false;
            if (!std.meta.eql(a.logical_type, b.logical_type)) return false;
        }
        return true;
    }
};

const Node = struct {
    kind: enum { primitive, structure, list } = .primitive,
    parent: ?*const Node = null,
    position: usize = 0,
    children: []const *Node = &.{},
    schema: usize = 0,
    nullable: bool = false,
    nested: bool = false,
    def: u16 = 0,
    element_rep: u16 = 0,
    leaf: usize = 0,
    store: Store = .fixed,
    width: usize = 0,
    utf8: bool = false,

    fn slotBytes(node: *const Node) usize {
        return if (node.width == 0) 4 else node.width;
    }
};

const Builder = struct {
    arena: std.mem.Allocator,
    schema: std.ArrayList(metadata.SchemaNode) = .empty,
    leaves: std.ArrayList(*const Node) = .empty,

    fn children(builder: *Builder, parent: *Node, source: *const Schema, def: u16, rep: u16) Error!void {
        const count = std.math.cast(usize, source.n_children) orelse return error.InvalidSchema;
        builder.schema.items[parent.schema].num_children = @intCast(count);
        if (count == 0) return;
        const nodes = try builder.arena.alloc(*Node, count);
        for (nodes, (source.children orelse return error.InvalidArray)[0..count], 0..) |*child, given, position| {
            child.* = try builder.node(given, def, rep);
            child.*.parent = parent;
            child.*.position = position;
            parent.nested = parent.nested or child.*.nested;
        }
        parent.children = nodes;
    }

    fn node(builder: *Builder, source: *const Schema, above: u16, rep: u16) Error!*Node {
        const format = try formatOf(source);
        if (source.dictionary != null) return error.UnsupportedType;
        const name = if (source.name) |name| std.mem.span(name) else "";
        if (name.len == 0) return error.InvalidSchema;
        const nullable = source.flags & 2 != 0;
        const def = above + @intFromBool(nullable);
        const at = builder.schema.items.len;
        try builder.schema.append(builder.arena, .{ .name = try builder.arena.dupe(u8, name), .repetition = if (nullable) .optional else .required });
        const result = try builder.arena.create(Node);
        result.* = .{ .schema = at, .nullable = nullable, .def = def };
        if (std.mem.eql(u8, format, "+s")) {
            result.kind = .structure;
            try builder.children(result, source, def, rep);
        } else if (std.mem.eql(u8, format, "+l") or std.mem.eql(u8, format, "+L")) {
            try builder.list(result, source, .list, rep);
            if (format[1] == 'L') result.store = .var64;
        } else if (std.mem.eql(u8, format, "+m")) {
            try builder.list(result, source, .map, rep);
            const entries = result.children[0];
            if (entries.kind != .structure or entries.nullable or entries.children.len != 2 or entries.children[0].nullable) return error.UnsupportedNesting;
            const nodes = builder.schema.items;
            nodes[entries.schema] = .{ .name = "key_value", .repetition = .repeated, .num_children = 2, .converted_type = .map_key_value };
            nodes[entries.children[0].schema].name = "key";
            nodes[entries.children[1].schema].name = "value";
        } else {
            const values = try annotated(try primitive(format), source.metadata);
            result.leaf = builder.leaves.items.len;
            result.nested = def > 1 or rep > 0;
            result.store = values.store;
            result.width = values.width;
            result.utf8 = values.utf8;
            const described = &builder.schema.items[at];
            described.physical_type = values.physical;
            described.logical_type = values.logical;
            if (values.physical == .fixed_len_byte_array) described.type_length = @intCast(values.width);
            try builder.leaves.append(builder.arena, result);
        }
        return result;
    }

    fn list(builder: *Builder, result: *Node, source: *const Schema, annotation: metadata.LogicalType, rep: u16) Error!void {
        if (source.n_children != 1) return error.UnsupportedNesting;
        result.kind = .list;
        result.store = .var32;
        result.element_rep = rep + 1;
        builder.schema.items[result.schema].logical_type = annotation;
        if (annotation == .list) try builder.schema.append(builder.arena, .{ .name = "list", .repetition = .repeated, .num_children = 1 });
        try builder.children(result, source, result.def + 1, rep + 1);
    }
};

const Store = enum { boolean, fixed, widen_i8, widen_u8, widen_i16, widen_u16, decimal, var32, var64, view };

const Primitive = struct { physical: metadata.PhysicalType, store: Store = .fixed, width: usize = 0, logical: ?metadata.LogicalType = null, utf8: bool = false };

const primitives = [_]struct { []const u8, Primitive }{
    .{ "b", .{ .physical = .boolean, .store = .boolean, .width = 1 } },
    .{ "c", .{ .physical = .int32, .store = .widen_i8, .width = 4, .logical = integer(8, true) } },
    .{ "C", .{ .physical = .int32, .store = .widen_u8, .width = 4, .logical = integer(8, false) } },
    .{ "s", .{ .physical = .int32, .store = .widen_i16, .width = 4, .logical = integer(16, true) } },
    .{ "S", .{ .physical = .int32, .store = .widen_u16, .width = 4, .logical = integer(16, false) } },
    .{ "i", .{ .physical = .int32, .width = 4, .logical = integer(32, true) } },
    .{ "I", .{ .physical = .int32, .width = 4, .logical = integer(32, false) } },
    .{ "l", .{ .physical = .int64, .width = 8, .logical = integer(64, true) } },
    .{ "L", .{ .physical = .int64, .width = 8, .logical = integer(64, false) } },
    .{ "e", .{ .physical = .fixed_len_byte_array, .width = 2, .logical = .float16 } },
    .{ "f", .{ .physical = .float, .width = 4 } },
    .{ "g", .{ .physical = .double, .width = 8 } },
    .{ "tdD", .{ .physical = .int32, .width = 4, .logical = .date } },
    .{ "ttm", .{ .physical = .int32, .width = 4, .logical = .{ .time = .{ .unit = .millis, .adjusted_to_utc = true } } } },
    .{ "ttu", .{ .physical = .int64, .width = 8, .logical = .{ .time = .{ .unit = .micros, .adjusted_to_utc = true } } } },
    .{ "ttn", .{ .physical = .int64, .width = 8, .logical = .{ .time = .{ .unit = .nanos, .adjusted_to_utc = true } } } },
    .{ "z", .{ .physical = .byte_array, .store = .var32 } },
    .{ "u", .{ .physical = .byte_array, .store = .var32, .logical = .string, .utf8 = true } },
    .{ "Z", .{ .physical = .byte_array, .store = .var64 } },
    .{ "U", .{ .physical = .byte_array, .store = .var64, .logical = .string, .utf8 = true } },
    .{ "vz", .{ .physical = .byte_array, .store = .view } },
    .{ "vu", .{ .physical = .byte_array, .store = .view, .logical = .string, .utf8 = true } },
};

fn integer(bit_width: u8, signed: bool) metadata.LogicalType {
    return .{ .integer = .{ .bit_width = bit_width, .signed = signed } };
}

fn formatOf(schema: *const Schema) Error![]const u8 {
    return std.mem.span(schema.format orelse return error.InvalidArray);
}

fn primitive(format: []const u8) Error!Primitive {
    for (primitives) |known| if (std.mem.eql(u8, known[0], format)) return known[1];
    if (std.mem.startsWith(u8, format, "w:")) {
        const width = std.fmt.parseInt(u31, format[2..], 10) catch return error.UnsupportedType;
        if (width > 0) return .{ .physical = .fixed_len_byte_array, .width = width };
    }
    if (std.mem.startsWith(u8, format, "d:")) {
        var parts = std.mem.splitScalar(u8, format[2..], ',');
        const precision = std.fmt.parseInt(i32, parts.first(), 10) catch return error.UnsupportedType;
        const scale = std.fmt.parseInt(i32, parts.rest(), 10) catch return error.UnsupportedType;
        if (precision < 1 or precision > 38 or scale < 0 or scale > precision) return error.UnsupportedType;
        return .{ .physical = .fixed_len_byte_array, .store = .decimal, .width = decimalBytes(@intCast(precision)), .logical = .{ .decimal = .{ .precision = precision, .scale = scale } } };
    }
    if (format.len >= 4 and std.mem.startsWith(u8, format, "ts") and format[3] == ':') {
        const unit: metadata.TimeUnit = switch (format[2]) {
            'm' => .millis,
            'u' => .micros,
            'n' => .nanos,
            else => return error.UnsupportedType,
        };
        return .{ .physical = .int64, .width = 8, .logical = .{ .timestamp = .{ .unit = unit, .adjusted_to_utc = format.len > 4 } } };
    }
    return error.UnsupportedType;
}

fn decimalBytes(precision: u8) usize {
    var power: u128 = 1;
    for (0..precision) |_| power *= 10;
    for (1..16) |bytes| if (@as(u128, 1) << @intCast(8 * bytes - 1) >= power) return bytes;
    return 16;
}

const extensions = [_]struct { []const u8, metadata.LogicalType }{ .{ "arrow.json", .json }, .{ "parquet.enum", .@"enum" }, .{ "parquet.bson", .bson } };

fn annotated(values: Primitive, pairs: ?[*]const u8) Error!Primitive {
    const name = (try extensionName(pairs)) orelse return values;
    var result = values;
    for (extensions) |known| if (std.mem.eql(u8, known[0], name)) {
        if (values.physical != .byte_array or values.utf8 != (known[1] != .bson)) return error.InvalidSchema;
        result.logical = known[1];
    };
    return result;
}

fn extensionName(pairs: ?[*]const u8) Error!?[]const u8 {
    const raw = pairs orelse return null;
    var at: usize = 0;
    for (0..try metadataCount(raw, &at)) |_| {
        const key = try metadataBytes(raw, &at);
        const value = try metadataBytes(raw, &at);
        if (std.mem.eql(u8, key, "ARROW:extension:name")) return value;
    }
    return null;
}

fn metadataCount(raw: [*]const u8, at: *usize) Error!usize {
    defer at.* += 4;
    return std.math.cast(usize, std.mem.readInt(i32, raw[at.*..][0..4], builtin.cpu.arch.endian())) orelse error.InvalidSchema;
}

fn metadataBytes(raw: [*]const u8, at: *usize) Error![]const u8 {
    const length = try metadataCount(raw, at);
    defer at.* += length;
    return raw[at.*..][0..length];
}

// --- Shredding ---

const block_entries = 64 * 1024;
const converted_rows = 8192;

pub const Shredder = struct {
    allocator: std.mem.Allocator,
    records: Records,
    entries: []reader.LeafEntries,
    lanes: []LaneBuffers,
    converted: Converted = .{},
    block_rows: usize = 1024,
    cost: usize = 0,

    pub fn init(allocator: std.mem.Allocator, schema: *const Schema) Error!Shredder {
        var records = try Records.init(allocator, schema);
        errdefer records.deinit();
        const entries = try allocator.alloc(reader.LeafEntries, records.leaves.len);
        errdefer allocator.free(entries);
        @memset(entries, .{});
        var levels: usize = 1;
        for (records.columns) |column| levels = @max(levels, column.max_definition_level + 1);
        const lanes = try allocator.alloc(LaneBuffers, levels);
        @memset(lanes, .{});
        return .{ .allocator = allocator, .records = records, .entries = entries, .lanes = lanes };
    }

    pub fn deinit(shredder: *Shredder) void {
        for (shredder.entries) |*entries| entries.deinit(shredder.allocator);
        for (shredder.lanes) |*lanes| lanes.deinit(shredder.allocator);
        shredder.allocator.free(shredder.entries);
        shredder.allocator.free(shredder.lanes);
        shredder.converted.deinit(shredder.allocator);
        shredder.records.deinit();
        shredder.* = undefined;
    }

    pub fn check(shredder: *const Shredder, array: *const Array) Error!usize {
        const rows = std.math.cast(usize, array.length) orelse return error.InvalidArray;
        try checkUsed(shredder.records.root, array, 0, rows);
        return rows;
    }

    pub fn take(shredder: *Shredder, array: *const Array, row: usize, most: usize) Error![2]usize {
        const root = shredder.records.root;
        var count = if (root.nested) @min(most, shredder.block_rows) else most;
        while (count > 1 and entriesWithin(root, array, row, row + count) > block_entries) count /= 2;
        return .{ count, try flatCost(&shredder.records, array, row, count) +| try shredder.shred(array, row, count) };
    }

    pub fn flatRows(shredder: *Shredder, leaf: usize, array: *const Array, row: usize, most: usize) Error!reader.FlatRows {
        const node = shredder.records.leaves[leaf];
        const lends = switch (node.store) {
            .boolean, .fixed, .var32 => true,
            else => false,
        };
        return rowsOf(node, shredder.allocator, &shredder.converted, try runOf(node, array, row, if (lends) most else @min(most, converted_rows)));
    }

    fn shred(shredder: *Shredder, array: *const Array, row: usize, count: usize) Error!usize {
        if (!shredder.records.root.nested) return 0;
        for (shredder.entries) |*entries| entries.clear();
        shredder.cost = 0;
        const own = &shredder.lanes[0];
        try own.add(shredder.allocator, 0, count, 0, 0, 0);
        var lanes = own.take(row);
        lanes.rep = &.{};
        try shredder.walk(shredder.records.root, array, lanes);
        for (shredder.entries) |*entries| entries.row_count = count;
        return shredder.cost;
    }

    fn walk(shredder: *Shredder, node: *const Node, array: *const Array, given: Lanes) Error!void {
        if (!node.nested) return;
        var lanes = given;
        lanes.base += startOf(array);
        const validity = bufferOf(array, 0);
        if (node.nullable) {
            const own = &shredder.lanes[node.def];
            try own.def.resize(shredder.allocator, lanes.def.len);
            if (validity != null) try own.index.resize(shredder.allocator, lanes.index.len);
            var k: usize = 0;
            while (k < lanes.def.len) : (k += lane_count) {
                const places: Places = lanes.index[k..][0..lane_count].*;
                const above: Levels = lanes.def[k..][0..lane_count].*;
                const present: @Vector(lane_count, bool) = if (validity) |bitmap| @bitCast(lanes.valid(bitmap, k)) else places != all_absent;
                own.def.items[k..][0..lane_count].* = @select(u16, present, @as(Levels, @splat(node.def)), above);
                if (validity != null) own.index.items[k..][0..lane_count].* = @select(u32, present, places, all_absent);
            }
            lanes.def = own.def.items;
            if (validity != null) lanes.index = own.index.items;
        } else if (validity) |bitmap| {
            var k: usize = 0;
            while (k < lanes.index.len) : (k += lane_count) if (lanes.present(k) & ~lanes.valid(bitmap, k) != 0) return error.InvalidArray;
        }
        switch (node.kind) {
            .primitive => try shredder.append(node, array, lanes),
            .structure => for (node.children, 0..) |child, i| try shredder.walk(child, array.children.?[i], lanes),
            .list => if (node.store == .var64) try shredder.elements(u64, node, array, lanes) else try shredder.elements(u32, node, array, lanes),
        }
    }

    fn elements(shredder: *Shredder, comptime Offset: type, node: *const Node, array: *const Array, lanes: Lanes) Error!void {
        const own = &shredder.lanes[node.def + 1];
        const offsets = offsetsOf(Offset, array);
        var lane: usize = 0;
        var taken: usize = 0;
        while (lane < lanes.count) {
            var base: ?usize = null;
            while (lane < lanes.count and own.count < block_entries) {
                const def = lanes.def[lane];
                const rep = if (lanes.rep.len > 0) lanes.rep[lane] else 0;
                const place = lanes.base + lanes.index[lane];
                const first: usize, const end: usize = if (lanes.index[lane] == absent) .{ 0, 0 } else .{ @intCast(offsets.?[place] + taken), @intCast(offsets.?[place + 1]) };
                if (first == end) {
                    try own.add(shredder.allocator, absent, 1, def, rep, rep);
                    lane += 1;
                    continue;
                }
                const from = base orelse first;
                if (first - from >= absent - block_entries) break;
                base = from;
                const count = @min(end - first, block_entries - own.count);
                try own.add(shredder.allocator, @intCast(first - from), count, def + 1, if (taken == 0) rep else node.element_rep, node.element_rep);
                taken += count;
                if (first + count < end) continue;
                taken = 0;
                lane += 1;
            }
            try shredder.walk(node.children[0], array.children.?[0], own.take(base orelse 0));
        }
    }

    fn append(shredder: *Shredder, node: *const Node, array: *const Array, lanes: Lanes) Error!void {
        const allocator = shredder.allocator;
        const entries = &shredder.entries[node.leaf];
        try entries.def_levels.appendSlice(allocator, lanes.def[0..lanes.count]);
        try entries.rep_levels.appendSlice(allocator, lanes.rep);
        const slots = bits.countAtLeast(lanes.def[0..lanes.count], shredder.records.columns[node.leaf].element_definition_level);
        shredder.cost += 2 * (lanes.count + lanes.rep.len) + slots * (1 + node.slotBytes());
        entries.len += lanes.count;
        var runs: Runs = .of(lanes);
        entries.values += runs.left;
        try entries.plain.ensureUnusedCapacity(allocator, runs.left * node.slotBytes());
        while (runs.next()) |next| {
            const run: Run = .{ .array = array, .first = lanes.base + next.first, .count = next.count };
            if (node.width > 0) {
                try convert(node, entries.plain.addManyAsSliceAssumeCapacity(run.count * node.width), run);
                continue;
            }
            const stored = switch (node.store) {
                .var32 => try appendArrays(u32, allocator, &entries.plain, node, run),
                .var64 => try appendArrays(u64, allocator, &entries.plain, node, run),
                else => try appendViews(allocator, &entries.plain, node, run),
            };
            shredder.cost += stored;
            entries.value_bytes += stored;
            if (entries.value_bytes > std.math.maxInt(u32)) return error.OffsetOverflow;
        }
    }
};

fn appendArrays(comptime Offset: type, allocator: std.mem.Allocator, plain: *std.ArrayList(u8), node: *const Node, run: Run) Error!usize {
    const offsets = offsetsOf(Offset, run.array).?[run.first..][0 .. run.count + 1];
    const begin: usize = @intCast(offsets[0]);
    const end: usize = @intCast(offsets[run.count]);
    if (end - begin > std.math.maxInt(u32)) return error.OffsetOverflow;
    const data = dataOf(run.array, end);
    const is_text = !node.utf8 or bits.isAscii(data[begin..]);
    try plain.ensureUnusedCapacity(allocator, end - begin + 4 * run.count);
    for (offsets[0..run.count], offsets[1..]) |from, to| {
        const value = data[@intCast(from)..@intCast(to)];
        if (!is_text and !bits.isUtf8(value)) return error.InvalidArray;
        appendPrefixed(plain, value);
    }
    return end - begin;
}

fn appendViews(allocator: std.mem.Allocator, plain: *std.ArrayList(u8), node: *const Node, run: Run) Error!usize {
    var stored: usize = 0;
    for (run.first..run.first + run.count) |place| {
        const value = try viewBytes(run.array, place);
        if (node.utf8 and !bits.isUtf8(value)) return error.InvalidArray;
        try plain.ensureUnusedCapacity(allocator, 4 + value.len);
        appendPrefixed(plain, value);
        stored += value.len;
    }
    return stored;
}

inline fn appendPrefixed(plain: *std.ArrayList(u8), value: []const u8) void {
    const out = plain.addManyAsSliceAssumeCapacity(4 + value.len);
    std.mem.writeInt(u32, out[0..4], @intCast(value.len), .little);
    encodings.copyBytes(out[4..], value);
}

fn entriesWithin(node: *const Node, array: *const Array, from: usize, to: usize) usize {
    if (!node.nested or from == to) return 0;
    var most = to - from;
    const first = from + startOf(array);
    const stop = to + startOf(array);
    switch (node.kind) {
        .primitive => {},
        .structure => for (node.children, 0..) |child, i| {
            most = @max(most, entriesWithin(child, array.children.?[i], first, stop));
        },
        .list => {
            const begin, const end = if (node.store == .var64) listed(u64, array, first, stop) else listed(u32, array, first, stop);
            most += entriesWithin(node.children[0], array.children.?[0], begin, end);
        },
    }
    return most;
}

fn listed(comptime Offset: type, array: *const Array, first: usize, stop: usize) [2]usize {
    const offsets = offsetsOf(Offset, array).?;
    return .{ @intCast(offsets[first]), @intCast(offsets[stop]) };
}

// --- Lanes ---

const lane_count = bits.level_block;
const absent = std.math.maxInt(u32);
const Places = @Vector(lane_count, u32);
const Levels = @Vector(lane_count, u16);
const all_absent: Places = @splat(absent);

const Lanes = struct {
    base: usize,
    count: usize,
    index: []const u32,
    def: []const u16,
    rep: []const u16,

    fn present(lanes: Lanes, k: usize) u64 {
        return @bitCast(@as(Places, lanes.index[k..][0..lane_count].*) != all_absent);
    }

    fn valid(lanes: Lanes, bitmap: [*]const u8, k: usize) u64 {
        const index = lanes.index[k..][0..lane_count];
        const first = lanes.base + index[0];
        if (index[0] != absent and @reduce(.And, @as(Places, index.*) == placesFrom(index[0]))) return bits.load64(bitmap[0 .. (first + lane_count + 7) / 8], first);
        var marks: u64 = 0;
        for (index, 0..) |place, i| {
            if (place != absent) marks |= @as(u64, @intFromBool(isSet(bitmap, lanes.base + place))) << @intCast(i);
        }
        return marks;
    }
};

const LaneBuffers = struct {
    count: usize = 0,
    room: usize = 0,
    index: std.ArrayList(u32) = .empty,
    def: std.ArrayList(u16) = .empty,
    rep: std.ArrayList(u16) = .empty,

    fn deinit(buffers: *LaneBuffers, allocator: std.mem.Allocator) void {
        inline for (.{ &buffers.index, &buffers.def, &buffers.rep }) |list| list.deinit(allocator);
    }

    fn grow(buffers: *LaneBuffers, allocator: std.mem.Allocator, needed: usize) error{OutOfMemory}!void {
        inline for (.{ &buffers.index, &buffers.def, &buffers.rep }) |list| {
            list.items.len = buffers.count;
            try list.ensureTotalCapacity(allocator, needed);
        }
        buffers.room = needed;
    }

    inline fn add(buffers: *LaneBuffers, allocator: std.mem.Allocator, first: u32, count: usize, def: u16, first_rep: u16, rep: u16) error{OutOfMemory}!void {
        const at = buffers.count;
        if (at + count + lane_count > buffers.room) try buffers.grow(allocator, 2 * (at + count) + lane_count);
        const step = 16;
        var k: usize = 0;
        while (k < count) : (k += step) {
            buffers.index.items.ptr[at + k ..][0..step].* = @as(@Vector(step, u32), @splat(first +% @as(u32, @intCast(k)))) +% std.simd.iota(u32, step);
            buffers.def.items.ptr[at + k ..][0..step].* = @splat(def);
            buffers.rep.items.ptr[at + k ..][0..step].* = @splat(rep);
        }
        buffers.rep.items.ptr[at] = first_rep;
        buffers.count += count;
    }

    fn take(buffers: *LaneBuffers, base: usize) Lanes {
        const count = buffers.count;
        const padded = std.mem.alignForward(usize, count, lane_count);
        const index = buffers.index.items.ptr[0..padded];
        const def = buffers.def.items.ptr[0..padded];
        @memset(index[count..], absent);
        @memset(def[count..], 0);
        buffers.count = 0;
        return .{ .base = base, .count = count, .index = index, .def = def, .rep = buffers.rep.items.ptr[0..count] };
    }
};

const Runs = struct {
    index: []const u32,
    left: usize = 0,
    last: u32 = 0,

    fn of(lanes: Lanes) Runs {
        var runs: Runs = .{ .index = lanes.index };
        var k: usize = 0;
        while (k < lanes.index.len) : (k += lane_count) runs.left += @popCount(lanes.present(k));
        if (runs.left == 0) return runs;
        k = lanes.index.len - 1;
        while (lanes.index[k] == absent) k -= 1;
        runs.last = lanes.index[k];
        return runs;
    }

    fn next(runs: *Runs) ?struct { first: u32, count: usize } {
        if (runs.left == 0) return null;
        var k: usize = 0;
        while (runs.index[k] == absent) k += 1;
        const first = runs.index[k];
        var count = runs.left;
        if (runs.last - first + 1 != count) {
            count = 0;
            while (runs.index[k] == first + count or runs.index[k] == absent) : (k += 1) count += @intFromBool(runs.index[k] != absent);
            runs.index = runs.index[k..];
        }
        runs.left -= count;
        return .{ .first = first, .count = count };
    }
};

inline fn placesFrom(first: u32) Places {
    return @as(Places, @splat(first)) +% std.simd.iota(u32, lane_count);
}

// --- Values of an Arrow array ---

const Run = struct {
    array: *const Array,
    first: usize,
    count: usize,
    validity: ?[*]const u8 = null,
    validity_first: usize = 0,

    fn holds(run: Run, k: usize) bool {
        return if (run.validity) |bitmap| isSet(bitmap, run.validity_first + k) else true;
    }

    fn marks(run: Run) []const u8 {
        return if (run.validity) |bitmap| bitmap[0 .. (run.validity_first + run.count + 7) / 8] else &.{};
    }

    fn nulls(run: Run) usize {
        return if (run.validity == null) 0 else run.count - bits.count(run.marks(), run.validity_first, run.count);
    }
};

fn runOf(node: *const Node, root: *const Array, row: usize, count: usize) Error!Run {
    var run: Run = if (node.parent) |parent| try runOf(parent, root, row, count) else .{ .array = root, .first = row, .count = count };
    if (node.parent != null) run.array = run.array.children.?[node.position];
    run.first += startOf(run.array);
    const bitmap = bufferOf(run.array, 0) orelse return run;
    if (node.nullable) {
        run.validity = bitmap;
        run.validity_first = run.first;
    } else for (0..count) |k| if (run.holds(k) and !isSet(bitmap, run.first + k)) return error.InvalidArray;
    return run;
}

fn flatCost(records: *const Records, array: *const Array, row: usize, count: usize) Error!usize {
    var cost = count *| records.flat_row_bytes;
    for (records.leaves) |leaf| if (!leaf.nested and leaf.width == 0) {
        const run = try runOf(leaf, array, row, count);
        cost +|= switch (leaf.store) {
            .var32 => arrayBytes(u32, run),
            .var64 => arrayBytes(u64, run),
            else => try viewLengths(run),
        };
    };
    return cost;
}

fn arrayBytes(comptime Offset: type, run: Run) usize {
    const offsets = offsetsOf(Offset, run.array).?[run.first..][0 .. run.count + 1];
    if (run.nulls() == 0) return @intCast(offsets[run.count] - offsets[0]);
    var total: usize = 0;
    for (offsets[0..run.count], offsets[1..], 0..) |from, to, k| {
        if (run.holds(k)) total += @intCast(to - from);
    }
    return total;
}

fn viewLengths(run: Run) Error!usize {
    var total: usize = 0;
    for (0..run.count) |k| if (run.holds(k)) {
        total += try viewLength(run.array, run.first + k);
    };
    return total;
}

const Converted = struct {
    values: std.ArrayList(u8) = .empty,
    offsets: std.ArrayList(u32) = .empty,

    fn deinit(converted: *Converted, allocator: std.mem.Allocator) void {
        converted.values.deinit(allocator);
        converted.offsets.deinit(allocator);
    }
};

fn rowsOf(node: *const Node, allocator: std.mem.Allocator, converted: *Converted, run: Run) Error!reader.FlatRows {
    const raw = bufferOf(run.array, 1).?;
    const stop = run.first + run.count;
    converted.values.clearRetainingCapacity();
    converted.offsets.clearRetainingCapacity();
    const rows: reader.FlatRows = .{ .len = run.count, .nulls = run.nulls(), .validity = run.marks(), .validity_start = run.validity_first, .values = switch (node.store) {
        .boolean => .{ .boolean = .{ .bitmap = raw[0 .. (stop + 7) / 8], .start = run.first } },
        .fixed => .{ .fixed = raw[run.first * node.width .. stop * node.width] },
        .widen_i8, .widen_u8, .widen_i16, .widen_u16, .decimal => blk: {
            const slots = try converted.values.addManyAsSlice(allocator, run.count * node.width);
            try convert(node, slots, run);
            break :blk .{ .fixed = slots };
        },
        .var32 => blk: {
            const offsets = offsetsOf(u32, run.array).?[run.first..][0 .. run.count + 1];
            break :blk .{ .bytes = .{ .offsets = offsets, .data = dataOf(run.array, offsets[run.count]) } };
        },
        .var64 => blk: {
            const offsets = offsetsOf(u64, run.array).?[run.first..][0 .. run.count + 1];
            for (try converted.offsets.addManyAsSlice(allocator, offsets.len), offsets) |*out, offset| out.* = std.math.cast(u32, offset - offsets[0]) orelse return error.OffsetOverflow;
            break :blk .{ .bytes = .{ .offsets = converted.offsets.items, .data = dataOf(run.array, @intCast(offsets[run.count]))[@intCast(offsets[0])..] } };
        },
        .view => blk: {
            try converted.offsets.append(allocator, 0);
            for (0..run.count) |k| {
                if (run.holds(k)) try appendWithin(allocator, &converted.values, try viewBytes(run.array, run.first + k));
                try converted.offsets.append(allocator, @intCast(converted.values.items.len));
            }
            break :blk .{ .bytes = .{ .offsets = converted.offsets.items, .data = converted.values.items } };
        },
    } };
    if (node.utf8) {
        const text = rows.values.bytes;
        if (!bits.isAscii(text.data[text.offsets[0]..])) for (text.offsets[0..run.count], text.offsets[1..], 0..) |from, to, k| {
            if (run.holds(k) and !bits.isUtf8(text.data[from..to])) return error.InvalidArray;
        };
    }
    return rows;
}

fn appendWithin(allocator: std.mem.Allocator, bytes: *std.ArrayList(u8), value: []const u8) Error!void {
    if (value.len > std.math.maxInt(u32) - bytes.items.len) return error.OffsetOverflow;
    try bytes.appendSlice(allocator, value);
}

fn convert(node: *const Node, out: []u8, run: Run) Error!void {
    const raw = bufferOf(run.array, 1).?;
    switch (node.store) {
        .boolean => for (out, run.first..) |*byte, place| {
            byte.* = @intFromBool(isSet(raw, place));
        },
        .fixed => encodings.copyBytes(out, raw[run.first * node.width ..][0..out.len]),
        .widen_i8 => widen(i8, out, raw[run.first..][0..run.count]),
        .widen_u8 => widen(u8, out, raw[run.first..][0..run.count]),
        .widen_i16 => widen(i16, out, raw[2 * run.first ..][0 .. 2 * run.count]),
        .widen_u16 => widen(u16, out, raw[2 * run.first ..][0 .. 2 * run.count]),
        .decimal => switch (node.width) {
            inline 1...16 => |width| try packDecimals(width, out, raw[16 * run.first ..][0 .. 16 * run.count], run),
            else => unreachable,
        },
        .var32, .var64, .view => unreachable,
    }
}

fn widen(comptime T: type, out: []u8, source: []const u8) void {
    const lanes = 16;
    const size = @sizeOf(T);
    const count = source.len / size;
    var k: usize = 0;
    if (builtin.cpu.arch.endian() == .little) while (k + lanes <= count) : (k += lanes) {
        const narrow = bits.loadAs(@Vector(lanes, T), source[k * size ..][0 .. lanes * size]);
        bits.storeAs(@Vector(lanes, i32), out[k * 4 ..][0 .. lanes * 4], narrow);
    };
    while (k < count) : (k += 1) std.mem.writeInt(i32, out[k * 4 ..][0..4], std.mem.readInt(T, source[k * size ..][0..size], .little), .little);
}

fn packDecimals(comptime width: usize, out: []u8, source: []const u8, run: Run) Error!void {
    const spare = 8 * (16 - width);
    for (0..run.count) |k| {
        const value = std.mem.littleToNative(i128, bits.loadAs(i128, source[k * 16 ..][0..16]));
        const top = value << spare;
        if (top >> spare != value and run.holds(k)) return error.DecimalOutOfRange;
        var big: [16]u8 = undefined;
        bits.storeAs(i128, &big, std.mem.nativeToBig(i128, top));
        out[k * width ..][0..width].* = big[0..width].*;
    }
}

fn viewLength(array: *const Array, index: usize) error{InvalidArray}!usize {
    return numberAt(bufferOf(array, 1).?[index * view_bytes ..][0..view_bytes], 0);
}

fn viewBytes(array: *const Array, index: usize) Error![]const u8 {
    const view = bufferOf(array, 1).?[index * view_bytes ..][0..view_bytes];
    const place = try locate(view, try viewSizes(array));
    const data = if (place.buffer) |buffer| bufferOf(array, 2 + buffer) orelse return error.InvalidArray else view;
    return data[place.offset..][0..place.length];
}

pub fn viewSizes(array: *const Array) error{InvalidArray}![]align(1) const i64 {
    const count: usize = @intCast(array.n_buffers - 3);
    if (count == 0) return &.{};
    return @as([*]align(1) const i64, @ptrCast(bufferOf(array, 2 + count) orelse return error.InvalidArray))[0..count];
}

pub fn checkViews(views: []const u8, sizes: []align(1) const i64) error{InvalidArray}!void {
    for (0..views.len / view_bytes) |i| _ = try locate(views[i * view_bytes ..][0..view_bytes], sizes);
}

fn locate(view: *const [view_bytes]u8, sizes: []align(1) const i64) error{InvalidArray}!struct { length: usize, buffer: ?usize = null, offset: usize = 4 } {
    const length = try numberAt(view, 0);
    if (length <= view_inline_max) return .{ .length = length };
    const buffer = try numberAt(view, 8);
    const offset = try numberAt(view, 12);
    if (buffer >= sizes.len) return error.InvalidArray;
    const size = std.math.cast(usize, sizes[buffer]) orelse return error.InvalidArray;
    if (offset + length > size) return error.InvalidArray;
    return .{ .length = length, .buffer = buffer, .offset = offset };
}

fn numberAt(view: *const [view_bytes]u8, at: usize) error{InvalidArray}!usize {
    return std.math.cast(usize, std.mem.readInt(i32, view[at..][0..4], .little)) orelse error.InvalidArray;
}

fn checkUsed(node: *const Node, array: *const Array, from: usize, to: usize) Error!void {
    if (array.dictionary != null) return error.UnsupportedType;
    const start = std.math.cast(usize, array.offset) orelse return error.InvalidArray;
    const length = std.math.cast(usize, array.length) orelse return error.InvalidArray;
    if (to > length or std.math.cast(usize, array.n_children) != node.children.len) return error.InvalidArray;
    if (node.children.len > 0 and array.children == null) return error.InvalidArray;
    if (from == to) return;
    const stop = try checkedAdd(start, to);
    _ = try checkedMul(try checkedAdd(stop, lane_count), @max(node.width, 16));
    switch (node.kind) {
        .structure => for (node.children, 0..) |child, i| try checkUsed(child, array.children.?[i], start + from, stop),
        .list => {
            const begin, const end = if (node.store == .var64) try checkOffsets(u64, array, start + from, stop) else try checkOffsets(u32, array, start + from, stop);
            try checkUsed(node.children[0], array.children.?[0], begin, end);
        },
        .primitive => {
            if (bufferOf(array, 1) == null or (node.store == .view and array.n_buffers < 3)) return error.InvalidArray;
            const end = switch (node.store) {
                .var32 => (try checkOffsets(u32, array, start + from, stop))[1],
                .var64 => (try checkOffsets(u64, array, start + from, stop))[1],
                else => 0,
            };
            if (end > 0 and bufferOf(array, 2) == null) return error.InvalidArray;
        },
    }
}

fn checkOffsets(comptime Offset: type, array: *const Array, first: usize, stop: usize) Error![2]usize {
    const offsets = offsetsOf(Offset, array) orelse return error.InvalidArray;
    return spanOf(Offset, offsets[first .. stop + 1]) orelse error.InvalidArray;
}

pub fn spanOf(comptime Offset: type, offsets: []align(1) const Offset) ?[2]usize {
    const last = offsets[offsets.len - 1];
    if (!bits.ascends(Offset, offsets) or last > std.math.maxInt(Offset) / 2) return null;
    return .{ @intCast(offsets[0]), std.math.cast(usize, last) orelse return null };
}

fn startOf(array: *const Array) usize {
    return @intCast(array.offset);
}

pub fn bufferOf(array: *const Array, index: usize) ?[*]const u8 {
    if (array.n_buffers <= index) return null;
    return @ptrCast((array.buffers orelse return null)[index]);
}

pub fn offsetsOf(comptime Offset: type, array: *const Array) ?[*]align(1) const Offset {
    return @ptrCast(bufferOf(array, 1));
}

fn dataOf(array: *const Array, end: usize) []const u8 {
    return if (end == 0) &.{} else bufferOf(array, 2).?[0..end];
}

fn isSet(bitmap: [*]const u8, index: usize) bool {
    return (bitmap[index >> 3] >> @intCast(index & 7)) & 1 == 1;
}

fn checkedAdd(a: usize, b: usize) error{InvalidArray}!usize {
    return std.math.add(usize, a, b) catch error.InvalidArray;
}

fn checkedMul(a: usize, b: usize) error{InvalidArray}!usize {
    return std.math.mul(usize, a, b) catch error.InvalidArray;
}

// --- Tests ---

test "[failure] - [arrow views]: a value past the 32-bit offset range is refused before it is copied" {
    const len = (@as(usize, 1) << 32) + 16;
    const page = std.heap.page_allocator;
    const reserved = (page.rawAlloc(len, .fromByteUnits(1), @returnAddress()) orelse return error.OutOfMemory)[0..len];
    defer page.rawFree(reserved, .fromByteUnits(1), @returnAddress());
    const stored = std.math.maxInt(u32) - 3;
    var bytes: std.ArrayList(u8) = .initBuffer(reserved);
    bytes.items.len = stored;
    try std.testing.expectError(error.OffsetOverflow, appendWithin(std.testing.allocator, &bytes, "abcdef"));
    try std.testing.expectEqual(@as(usize, stored), bytes.items.len);
}
