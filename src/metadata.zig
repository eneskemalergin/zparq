//! Parses the Parquet `FileMetaData` footer into flat schema, column, and
//! row-group tables.
//!
//! Every allocation comes from the allocator passed to `parse`, which callers
//! use as an arena released with the reader. Names, key-value pairs, and
//! statistics bytes borrow from the footer bytes, so the footer must outlive
//! the returned `FileMetaData`.

const std = @import("std");
const budget_mod = @import("budget.zig");
const compat = @import("compat.zig");

const thrift = @import("thrift.zig");

pub const PhysicalType = enum(i32) {
    boolean = 0,
    int32 = 1,
    int64 = 2,
    int96 = 3,
    float = 4,
    double = 5,
    byte_array = 6,
    fixed_len_byte_array = 7,
    _,
};

pub const Repetition = enum(i32) {
    required = 0,
    optional = 1,
    repeated = 2,
    _,
};

pub const ConvertedType = enum(i32) {
    utf8 = 0,
    map = 1,
    map_key_value = 2,
    list = 3,
    @"enum" = 4,
    decimal = 5,
    date = 6,
    time_millis = 7,
    time_micros = 8,
    timestamp_millis = 9,
    timestamp_micros = 10,
    uint_8 = 11,
    uint_16 = 12,
    uint_32 = 13,
    uint_64 = 14,
    int_8 = 15,
    int_16 = 16,
    int_32 = 17,
    int_64 = 18,
    json = 19,
    bson = 20,
    interval = 21,
    _,
};

pub const Encoding = enum(i32) {
    plain = 0,
    plain_dictionary = 2,
    rle = 3,
    bit_packed = 4,
    delta_binary_packed = 5,
    delta_length_byte_array = 6,
    delta_byte_array = 7,
    rle_dictionary = 8,
    byte_stream_split = 9,
    alp = 10,
    _,
};

pub const Codec = enum(i32) {
    uncompressed = 0,
    snappy = 1,
    gzip = 2,
    lzo = 3,
    brotli = 4,
    /// Deprecated Hadoop framing of LZ4, distinct from `lz4_raw`.
    lz4 = 5,
    zstd = 6,
    lz4_raw = 7,
    _,
};

pub const TimeUnit = enum { millis, micros, nanos };

pub const Decimal = struct { scale: i32, precision: i32 };

pub const Time = struct { adjusted_to_utc: bool, unit: TimeUnit };

pub const Integer = struct { bit_width: u8, signed: bool };

pub const Geography = struct { crs: ?[]const u8, algorithm: ?i32 };

/// The `LogicalType` annotation of a schema node. `unknown` is the spec's
/// `UNKNOWN` member (a column whose values are always null). `unrecognized`
/// holds the union member id of an annotation this reader does not know;
/// the physical values of such a column still decode.
pub const LogicalType = union(enum) {
    string,
    map,
    list,
    @"enum",
    decimal: Decimal,
    date,
    time: Time,
    timestamp: Time,
    integer: Integer,
    unknown,
    json,
    bson,
    uuid,
    float16,
    variant: ?i8,
    geometry: ?[]const u8,
    geography: Geography,
    file,
    unrecognized: i16,
};

pub const ColumnOrder = enum { type_defined, ieee_754_total, int96_timestamp, unrecognized };

/// The ConvertedType that matches a logical type. Writers must write it beside
/// the logical type where one exists, for readers that predate logical types.
pub fn convertedOf(logical: LogicalType) ?ConvertedType {
    return switch (logical) {
        .string => .utf8,
        .@"enum" => .@"enum",
        .json => .json,
        .bson => .bson,
        .map => .map,
        .list => .list,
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

/// One element of the flattened schema, in the file's depth-first order.
/// Element 0 is the root group.
pub const SchemaNode = struct {
    name: []const u8,
    physical_type: ?PhysicalType = null,
    type_length: ?i32 = null,
    repetition: ?Repetition = null,
    num_children: u32 = 0,
    converted_type: ?ConvertedType = null,
    scale: ?i32 = null,
    precision: ?i32 = null,
    field_id: ?i32 = null,
    logical_type: ?LogicalType = null,

    /// A node without a physical type is a group, including a group that
    /// declares zero children.
    pub fn isGroup(node: SchemaNode) bool {
        return node.num_children > 0 or node.physical_type == null;
    }
};

/// A leaf column: the unit Parquet stores in one column chunk per row group.
pub const Column = struct {
    /// Index of the leaf in `FileMetaData.schema`.
    node: u32,
    /// Names from the root's child down to the leaf.
    path: []const []const u8,
    physical_type: PhysicalType,
    type_length: i32,
    max_definition_level: u16,
    max_repetition_level: u16,
    /// Definition level of the innermost repeated node on the path, or 0
    /// when the column is not repeated. An entry whose definition level is
    /// at least this holds a list element, possibly null.
    element_definition_level: u16,
};

/// Encodings named by a column chunk. Bit `n` is encoding id `n`; ids at or
/// above 31 set bit 31.
pub const EncodingSet = struct {
    bits: u32 = 0,

    pub fn add(set: *EncodingSet, encoding: Encoding) void {
        const id = compat.enumToInt(encoding);
        const bit: u5 = if (id >= 0 and id < 31) @intCast(id) else 31;
        set.bits |= @as(u32, 1) << bit;
    }

    pub fn has(set: EncodingSet, encoding: Encoding) bool {
        const id = compat.enumToInt(encoding);
        if (id < 0 or id > 31) return false;
        return set.bits & (@as(u32, 1) << @intCast(id)) != 0;
    }
};

/// Column chunk statistics. `min_value` and `max_value` use the column order;
/// the deprecated `min` and `max` fields used signed byte order and are kept
/// separately. All byte slices borrow from the footer.
pub const Statistics = struct {
    min_value: ?[]const u8 = null,
    max_value: ?[]const u8 = null,
    min_deprecated: ?[]const u8 = null,
    max_deprecated: ?[]const u8 = null,
    null_count: ?i64 = null,
    distinct_count: ?i64 = null,
    nan_count: ?i64 = null,
    is_min_value_exact: ?bool = null,
    is_max_value_exact: ?bool = null,
};

pub const IndexLocation = struct { offset: i64, length: i32 };

pub const ColumnChunk = struct {
    /// Set when the chunk's data lives in another file.
    file_path: ?[]const u8 = null,
    /// False when the chunk has no plaintext `ColumnMetaData`, which is the
    /// case for an encrypted column.
    has_metadata: bool = false,
    /// True when the chunk's `path_in_schema` differs from the schema leaf path.
    /// The column is refused when it is read; the file still opens.
    path_mismatch: bool = false,
    /// True when the chunk carries `crypto_metadata` or
    /// `encrypted_column_metadata`.
    encrypted: bool = false,
    physical_type: PhysicalType = .boolean,
    encodings: EncodingSet = .{},
    codec: Codec = .uncompressed,
    num_values: i64 = 0,
    total_uncompressed_size: i64 = 0,
    total_compressed_size: i64 = 0,
    data_page_offset: i64 = 0,
    index_page_offset: ?i64 = null,
    dictionary_page_offset: ?i64 = null,
    statistics: ?Statistics = null,
    bloom_filter_offset: ?i64 = null,
    bloom_filter_length: ?i32 = null,
    offset_index: ?IndexLocation = null,
    column_index: ?IndexLocation = null,
};

pub const RowGroup = struct {
    num_rows: i64,
    total_byte_size: i64,
    file_offset: ?i64 = null,
    total_compressed_size: ?i64 = null,
    ordinal: ?i16 = null,
    columns: []ColumnChunk,
};

pub const KeyValue = struct {
    key: []const u8,
    value: ?[]const u8,
};

pub const FileMetaData = struct {
    version: i32,
    num_rows: i64,
    schema: []SchemaNode,
    columns: []Column,
    row_groups: []RowGroup,
    key_value_metadata: []KeyValue,
    created_by: ?[]const u8,
    column_orders: []ColumnOrder,
    /// True when the footer carries `encryption_algorithm`, which marks a
    /// file written with a plaintext footer and encrypted columns.
    encrypted: bool,
};

pub const Limits = struct {
    max_schema_elements: u32 = 1_000_000,
    max_nesting: u16 = 64,
    /// Bytes the parsed footer may occupy: its tables, paths, and key-value
    /// pairs, each counted at its in-memory size. The parsed form is much
    /// larger than the footer bytes, so this bound is separate from the footer's.
    max_metadata_bytes: usize = 256 * 1024 * 1024,
};

pub const Error = error{
    InvalidThrift,
    InvalidSchema,
    InvalidMetadata,
    SchemaTooDeep,
    MetadataTooLarge,
    OutOfMemory,
};

/// Parses a footer. `allocator` should be an arena: partial state is not
/// freed on error. Every allocation is charged to `limits.max_metadata_bytes`
/// before it is made, and a parse past that budget returns `MetadataTooLarge`.
pub fn parse(backing: std.mem.Allocator, footer: []const u8, limits: Limits) Error!FileMetaData {
    var budget: budget_mod.Budget = .{ .used = 0, .limit = limits.max_metadata_bytes };
    var charged: budget_mod.Allocator = .{ .backing = backing, .budget = &budget };
    return parseCharged(charged.allocator(), footer, limits) catch |err| {
        return if (err == error.OutOfMemory and budget.denied) error.MetadataTooLarge else err;
    };
}

fn parseCharged(allocator: std.mem.Allocator, footer: []const u8, limits: Limits) Error!FileMetaData {
    var r = thrift.Reader.init(footer);
    var meta: FileMetaData = .{
        .version = 0,
        .num_rows = 0,
        .schema = &.{},
        .columns = &.{},
        .row_groups = &.{},
        .key_value_metadata = &.{},
        .created_by = null,
        .column_orders = &.{},
        .encrypted = false,
    };
    var seen_schema = false;
    var seen_row_groups = false;
    var seen_num_rows = false;
    var deferred_groups: ?[]const u8 = null;

    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .i32) {
            meta.version = try r.readI32();
        } else return error.InvalidThrift,
        2 => if (field.type == .list) {
            const list = try r.readListBegin();
            if (list.elem != .@"struct") return error.InvalidThrift;
            if (list.len == 0) return error.InvalidSchema;
            if (list.len > limits.max_schema_elements) return error.InvalidSchema;
            const nodes = try allocator.alloc(SchemaNode, list.len);
            for (nodes) |*node| node.* = try parseSchemaElement(&r);
            meta.schema = nodes;
            meta.columns = try buildColumns(allocator, nodes, limits);
            seen_schema = true;
        } else return error.InvalidThrift,
        3 => if (field.type == .i64) {
            meta.num_rows = try r.readI64();
            seen_num_rows = true;
        } else return error.InvalidThrift,
        4 => if (field.type == .list) {
            if (seen_schema) {
                meta.row_groups = try parseRowGroups(allocator, &r, meta.columns);
                deferred_groups = null;
            } else {
                // Thrift fields may arrive in any order. Delay allocations
                // until the schema can validate each group's column count.
                const start = r.pos;
                try r.skipField(field.type);
                deferred_groups = footer[start..r.pos];
            }
            seen_row_groups = true;
        } else return error.InvalidThrift,
        5 => if (field.type == .list) {
            meta.key_value_metadata = try parseKeyValues(allocator, &r);
        } else return error.InvalidThrift,
        6 => if (field.type == .binary) {
            meta.created_by = try r.readBinary();
        } else return error.InvalidThrift,
        7 => if (field.type == .list) {
            meta.column_orders = try parseColumnOrders(allocator, &r);
        } else return error.InvalidThrift,
        8 => if (field.type == .@"struct") {
            meta.encrypted = true;
            try r.skipField(field.type);
        } else return error.InvalidThrift,
        else => try r.skipField(field.type),
    };
    if (!seen_schema or !seen_row_groups or !seen_num_rows) return error.InvalidMetadata;
    if (meta.num_rows < 0) return error.InvalidMetadata;
    if (deferred_groups) |bytes| {
        var groups_reader = thrift.Reader.init(bytes);
        meta.row_groups = try parseRowGroups(allocator, &groups_reader, meta.columns);
    }
    // The file's row count is the sum of its row groups, whatever the footer declares.
    var rows: i64 = 0;
    for (meta.row_groups) |group| {
        if (group.columns.len != meta.columns.len) return error.InvalidMetadata;
        rows = std.math.add(i64, rows, group.num_rows) catch return error.InvalidMetadata;
    }
    meta.num_rows = rows;
    return meta;
}

/// Finds a leaf by its dotted path, for example `"a.b.c"`.
pub fn findColumn(columns: []const Column, dotted_path: []const u8) ?usize {
    for (columns, 0..) |column, index| {
        if (pathEquals(column.path, dotted_path)) return index;
    }
    return null;
}

fn pathEquals(path: []const []const u8, dotted: []const u8) bool {
    var rest = dotted;
    for (path, 0..) |name, i| {
        if (!std.mem.startsWith(u8, rest, name)) return false;
        rest = rest[name.len..];
        if (i + 1 == path.len) return rest.len == 0;
        if (rest.len == 0 or rest[0] != '.') return false;
        rest = rest[1..];
    }
    return false;
}

// --- Schema ---

fn parseSchemaElement(r: *thrift.Reader) Error!SchemaNode {
    try r.enter();
    defer r.depth -= 1;
    var node: SchemaNode = .{ .name = "" };
    var seen_name = false;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .i32) {
            node.physical_type = compat.enumFromInt(PhysicalType, try r.readI32());
        } else return error.InvalidThrift,
        2 => if (field.type == .i32) {
            node.type_length = try r.readI32();
        } else return error.InvalidThrift,
        3 => if (field.type == .i32) {
            // Checked here, not where the schema is flattened, so the root
            // element is checked too.
            const repetition: Repetition = compat.enumFromInt(Repetition, try r.readI32());
            switch (repetition) {
                .required, .optional, .repeated => node.repetition = repetition,
                _ => return error.InvalidSchema,
            }
        } else return error.InvalidThrift,
        4 => if (field.type == .binary) {
            node.name = try r.readBinary();
            seen_name = true;
        } else return error.InvalidThrift,
        5 => if (field.type == .i32) {
            const count = try r.readI32();
            if (count < 0) return error.InvalidSchema;
            node.num_children = @intCast(count);
        } else return error.InvalidThrift,
        6 => if (field.type == .i32) {
            node.converted_type = compat.enumFromInt(ConvertedType, try r.readI32());
        } else return error.InvalidThrift,
        7 => if (field.type == .i32) {
            node.scale = try r.readI32();
        } else return error.InvalidThrift,
        8 => if (field.type == .i32) {
            node.precision = try r.readI32();
        } else return error.InvalidThrift,
        9 => if (field.type == .i32) {
            node.field_id = try r.readI32();
        } else try r.skipField(field.type),
        10 => if (field.type == .@"struct") {
            node.logical_type = try parseLogicalType(r);
        } else return error.InvalidThrift,
        else => try r.skipField(field.type),
    };
    if (!seen_name) return error.InvalidThrift;
    return node;
}

/// A union holds exactly one member. Any field counts as a member, known or
/// not, so a union with no member or with two is malformed.
fn parseLogicalType(r: *thrift.Reader) Error!LogicalType {
    try r.enter();
    defer r.depth -= 1;
    var result: ?LogicalType = null;
    var fields: usize = 0;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| {
        fields += 1;
        if (fields > 1) return error.InvalidThrift;
        if (field.type != .@"struct") {
            if (isLogicalTypeMember(field.id)) return error.InvalidThrift;
            try r.skipField(field.type);
            continue;
        }
        result = switch (field.id) {
            1 => try skipEmpty(r, .string),
            2 => try skipEmpty(r, .map),
            3 => try skipEmpty(r, .list),
            4 => try skipEmpty(r, .@"enum"),
            5 => .{ .decimal = try parseDecimal(r) },
            6 => try skipEmpty(r, .date),
            7 => .{ .time = try parseTime(r) },
            8 => .{ .timestamp = try parseTime(r) },
            10 => .{ .integer = try parseInteger(r) },
            11 => try skipEmpty(r, .unknown),
            12 => try skipEmpty(r, .json),
            13 => try skipEmpty(r, .bson),
            14 => try skipEmpty(r, .uuid),
            15 => try skipEmpty(r, .float16),
            16 => .{ .variant = try parseVariant(r) },
            17 => .{ .geometry = try parseGeometry(r) },
            18 => .{ .geography = try parseGeography(r) },
            19 => try skipEmpty(r, .file),
            else => blk: {
                try r.skipStruct();
                break :blk .{ .unrecognized = field.id };
            },
        };
    }
    return result orelse error.InvalidThrift;
}

fn skipEmpty(r: *thrift.Reader, comptime tag: std.meta.Tag(LogicalType)) Error!LogicalType {
    try r.skipStruct();
    return @unionInit(LogicalType, @tagName(tag), {});
}

/// Ids of the `LogicalType` members this reader maps. Any other id is an
/// unknown field.
fn isLogicalTypeMember(id: i16) bool {
    return switch (id) {
        1...8, 10...19 => true,
        else => false,
    };
}

fn parseDecimal(r: *thrift.Reader) Error!Decimal {
    try r.enter();
    defer r.depth -= 1;
    var scale: ?i32 = null;
    var precision: ?i32 = null;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .i32) {
            scale = try r.readI32();
        } else return error.InvalidThrift,
        2 => if (field.type == .i32) {
            precision = try r.readI32();
        } else return error.InvalidThrift,
        else => try r.skipField(field.type),
    };
    return .{
        .scale = scale orelse return error.InvalidThrift,
        .precision = precision orelse return error.InvalidThrift,
    };
}

fn parseTime(r: *thrift.Reader) Error!Time {
    try r.enter();
    defer r.depth -= 1;
    var utc: ?bool = null;
    var unit: ?TimeUnit = null;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.isBool()) {
            utc = field.boolValue();
        } else return error.InvalidThrift,
        2 => if (field.type == .@"struct") {
            unit = try parseTimeUnit(r);
        } else return error.InvalidThrift,
        else => try r.skipField(field.type),
    };
    return .{
        .adjusted_to_utc = utc orelse return error.InvalidThrift,
        .unit = unit orelse return error.InvalidThrift,
    };
}

fn parseTimeUnit(r: *thrift.Reader) Error!TimeUnit {
    try r.enter();
    defer r.depth -= 1;
    var unit: ?TimeUnit = null;
    var fields: usize = 0;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| {
        // A union carries one member, known or not. An unknown unit cannot
        // say how timestamps are read, so it is an error.
        fields += 1;
        if (fields > 1) return error.InvalidThrift;
        if (field.type != .@"struct") {
            if (field.id >= 1 and field.id <= 3) return error.InvalidThrift;
            try r.skipField(field.type);
            continue;
        }
        try r.skipStruct();
        unit = switch (field.id) {
            1 => .millis,
            2 => .micros,
            3 => .nanos,
            else => return error.InvalidThrift,
        };
    }
    return unit orelse error.InvalidThrift;
}

fn parseInteger(r: *thrift.Reader) Error!Integer {
    try r.enter();
    defer r.depth -= 1;
    var bit_width: ?i8 = null;
    var signed: ?bool = null;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .i8) {
            bit_width = try r.readI8();
        } else return error.InvalidThrift,
        2 => if (field.isBool()) {
            signed = field.boolValue();
        } else return error.InvalidThrift,
        else => try r.skipField(field.type),
    };
    const width = bit_width orelse return error.InvalidThrift;
    if (width != 8 and width != 16 and width != 32 and width != 64) return error.InvalidSchema;
    return .{ .bit_width = @intCast(width), .signed = signed orelse return error.InvalidThrift };
}

fn parseVariant(r: *thrift.Reader) Error!?i8 {
    try r.enter();
    defer r.depth -= 1;
    var version: ?i8 = null;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .i8) {
            version = try r.readI8();
        } else return error.InvalidThrift,
        else => try r.skipField(field.type),
    };
    return version;
}

fn parseGeometry(r: *thrift.Reader) Error!?[]const u8 {
    try r.enter();
    defer r.depth -= 1;
    var crs: ?[]const u8 = null;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .binary) {
            crs = try r.readBinary();
        } else return error.InvalidThrift,
        else => try r.skipField(field.type),
    };
    return crs;
}

fn parseGeography(r: *thrift.Reader) Error!Geography {
    try r.enter();
    defer r.depth -= 1;
    var geography: Geography = .{ .crs = null, .algorithm = null };
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .binary) {
            geography.crs = try r.readBinary();
        } else return error.InvalidThrift,
        2 => if (field.type == .i32) {
            geography.algorithm = try r.readI32();
        } else return error.InvalidThrift,
        else => try r.skipField(field.type),
    };
    return geography;
}

/// Derives leaf columns, paths, and level maxima from the flattened schema.
pub fn buildColumns(allocator: std.mem.Allocator, nodes: []const SchemaNode, limits: Limits) Error![]Column {
    const Frame = struct { remaining: u32, def: u16, rep: u16, element_def: u16 };

    var leaf_count: usize = 0;
    for (nodes[1..]) |node| {
        if (!node.isGroup()) leaf_count += 1;
    }
    const columns = try allocator.alloc(Column, leaf_count);
    const stack = try allocator.alloc(Frame, @as(usize, limits.max_nesting) + 1);
    const names = try allocator.alloc([]const u8, @as(usize, limits.max_nesting) + 1);

    var depth: usize = 0;
    stack[0] = .{ .remaining = nodes[0].num_children, .def = 0, .rep = 0, .element_def = 0 };
    var column_index: usize = 0;
    var index: usize = 1;
    while (index < nodes.len) : (index += 1) {
        while (stack[depth].remaining == 0) {
            if (depth == 0) return error.InvalidSchema;
            depth -= 1;
        }
        stack[depth].remaining -= 1;
        const node = nodes[index];
        const parent = stack[depth];
        var def = parent.def;
        var rep = parent.rep;
        var element_def = parent.element_def;
        switch (node.repetition orelse return error.InvalidSchema) {
            .required => {},
            .optional => def += 1,
            .repeated => {
                def += 1;
                rep += 1;
                element_def = def;
            },
            _ => return error.InvalidSchema,
        }
        if (depth + 1 > limits.max_nesting) return error.SchemaTooDeep;
        names[depth] = node.name;
        if (node.isGroup()) {
            depth += 1;
            stack[depth] = .{ .remaining = node.num_children, .def = def, .rep = rep, .element_def = element_def };
            continue;
        }
        const physical_type = node.physical_type orelse return error.InvalidSchema;
        const type_length = node.type_length orelse 0;
        if (physical_type == .fixed_len_byte_array and type_length <= 0) return error.InvalidSchema;
        columns[column_index] = .{
            .node = @intCast(index),
            .path = try allocator.dupe([]const u8, names[0 .. depth + 1]),
            .physical_type = physical_type,
            .type_length = type_length,
            .max_definition_level = def,
            .max_repetition_level = rep,
            .element_definition_level = element_def,
        };
        column_index += 1;
    }
    // Every group's declared children must be present.
    for (stack[0 .. depth + 1]) |frame| {
        if (frame.remaining != 0) return error.InvalidSchema;
    }
    return columns;
}

// --- Row groups and column chunks ---

fn parseRowGroups(allocator: std.mem.Allocator, r: *thrift.Reader, columns: []const Column) Error![]RowGroup {
    const list = try r.readListBegin();
    if (list.elem != .@"struct") return error.InvalidThrift;
    const groups = try allocator.alloc(RowGroup, list.len);
    for (groups) |*group| group.* = try parseRowGroup(allocator, r, columns);
    return groups;
}

fn parseRowGroup(allocator: std.mem.Allocator, r: *thrift.Reader, columns: []const Column) Error!RowGroup {
    try r.enter();
    defer r.depth -= 1;
    var group: RowGroup = .{ .num_rows = 0, .total_byte_size = 0, .columns = &.{} };
    var seen_columns = false;
    var seen_num_rows = false;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .list) {
            const list = try r.readListBegin();
            if (list.elem != .@"struct") return error.InvalidThrift;
            if (list.len != columns.len) return error.InvalidMetadata;
            const chunks = try allocator.alloc(ColumnChunk, list.len);
            for (chunks, columns) |*chunk, column| chunk.* = try parseColumnChunk(r, column.path);
            group.columns = chunks;
            seen_columns = true;
        } else return error.InvalidThrift,
        2 => if (field.type == .i64) {
            group.total_byte_size = try r.readI64();
        } else try r.skipField(field.type),
        3 => if (field.type == .i64) {
            group.num_rows = try r.readI64();
            seen_num_rows = true;
        } else return error.InvalidThrift,
        5 => if (field.type == .i64) {
            group.file_offset = try r.readI64();
        } else try r.skipField(field.type),
        6 => if (field.type == .i64) {
            group.total_compressed_size = try r.readI64();
        } else try r.skipField(field.type),
        7 => if (field.type == .i16) {
            group.ordinal = try r.readI16();
        } else try r.skipField(field.type),
        else => try r.skipField(field.type),
    };
    if (!seen_columns or !seen_num_rows) return error.InvalidMetadata;
    if (group.num_rows < 0) return error.InvalidMetadata;
    return group;
}

fn parseColumnChunk(r: *thrift.Reader, path: []const []const u8) Error!ColumnChunk {
    try r.enter();
    defer r.depth -= 1;
    var chunk: ColumnChunk = .{};
    var offset_index_offset: ?i64 = null;
    var offset_index_length: ?i32 = null;
    var column_index_offset: ?i64 = null;
    var column_index_length: ?i32 = null;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .binary) {
            chunk.file_path = try r.readBinary();
        } else return error.InvalidThrift,
        3 => if (field.type == .@"struct") {
            try parseColumnMetaData(r, &chunk, path);
            chunk.has_metadata = true;
        } else return error.InvalidThrift,
        4 => if (field.type == .i64) {
            offset_index_offset = try r.readI64();
        } else try r.skipField(field.type),
        5 => if (field.type == .i32) {
            offset_index_length = try r.readI32();
        } else try r.skipField(field.type),
        6 => if (field.type == .i64) {
            column_index_offset = try r.readI64();
        } else try r.skipField(field.type),
        7 => if (field.type == .i32) {
            column_index_length = try r.readI32();
        } else try r.skipField(field.type),
        8 => if (field.type == .@"struct") {
            chunk.encrypted = true;
            try r.skipField(field.type);
        } else return error.InvalidThrift,
        9 => if (field.type == .binary) {
            chunk.encrypted = true;
            try r.skipField(field.type);
        } else return error.InvalidThrift,
        else => try r.skipField(field.type),
    };
    if (offset_index_offset) |offset| {
        if (offset_index_length) |length| chunk.offset_index = .{ .offset = offset, .length = length };
    }
    if (column_index_offset) |offset| {
        if (column_index_length) |length| chunk.column_index = .{ .offset = offset, .length = length };
    }
    return chunk;
}

/// `path` is the leaf's name path in the schema. The chunk's copy of it is
/// checked against it; a mismatch is recorded, and the column is refused when read.
fn parseColumnMetaData(r: *thrift.Reader, chunk: *ColumnChunk, path: []const []const u8) Error!void {
    try r.enter();
    defer r.depth -= 1;
    var seen: u8 = 0;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .i32) {
            chunk.physical_type = compat.enumFromInt(PhysicalType, try r.readI32());
            seen |= 1;
        } else return error.InvalidThrift,
        2 => if (field.type == .list) {
            const list = try r.readListBegin();
            // Some writers emit i16 elements. Nothing decodes from this set,
            // so elements of another type are skipped.
            for (0..list.len) |_| {
                if (list.elem != .i32) {
                    try r.skipElement(list.elem);
                    continue;
                }
                chunk.encodings.add(compat.enumFromInt(Encoding, try r.readI32()));
            }
        } else return error.InvalidThrift,
        3 => if (field.type == .list) {
            const list = try r.readListBegin();
            if (list.elem != .binary) return error.InvalidThrift;
            if (list.len != path.len) {
                chunk.path_mismatch = true;
                for (0..list.len) |_| try r.skipElement(.binary);
            } else for (path) |name| {
                if (!std.mem.eql(u8, try r.readBinary(), name)) chunk.path_mismatch = true;
            }
        } else return error.InvalidThrift,
        4 => if (field.type == .i32) {
            chunk.codec = compat.enumFromInt(Codec, try r.readI32());
            seen |= 2;
        } else return error.InvalidThrift,
        5 => if (field.type == .i64) {
            chunk.num_values = try r.readI64();
            seen |= 4;
        } else return error.InvalidThrift,
        6 => if (field.type == .i64) {
            chunk.total_uncompressed_size = try r.readI64();
        } else return error.InvalidThrift,
        7 => if (field.type == .i64) {
            chunk.total_compressed_size = try r.readI64();
            seen |= 8;
        } else return error.InvalidThrift,
        9 => if (field.type == .i64) {
            chunk.data_page_offset = try r.readI64();
            seen |= 16;
        } else return error.InvalidThrift,
        10 => if (field.type == .i64) {
            chunk.index_page_offset = try r.readI64();
        } else try r.skipField(field.type),
        11 => if (field.type == .i64) {
            chunk.dictionary_page_offset = try r.readI64();
        } else return error.InvalidThrift,
        12 => if (field.type == .@"struct") {
            chunk.statistics = try parseStatistics(r);
        } else try r.skipField(field.type),
        14 => if (field.type == .i64) {
            chunk.bloom_filter_offset = try r.readI64();
        } else try r.skipField(field.type),
        15 => if (field.type == .i32) {
            chunk.bloom_filter_length = try r.readI32();
        } else try r.skipField(field.type),
        else => try r.skipField(field.type),
    };
    if (seen != 31) return error.InvalidMetadata;
    // A chunk with values has at least one page, and every page has a header.
    if (chunk.num_values > 0 and chunk.total_compressed_size == 0) return error.InvalidMetadata;
}

/// Parses a `Statistics` struct whose field header was just read. Page
/// headers use the same struct.
pub fn parseStatistics(r: *thrift.Reader) thrift.Error!Statistics {
    try r.enter();
    defer r.depth -= 1;
    var stats: Statistics = .{};
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .binary) {
            stats.max_deprecated = try r.readBinary();
        } else try r.skipField(field.type),
        2 => if (field.type == .binary) {
            stats.min_deprecated = try r.readBinary();
        } else try r.skipField(field.type),
        3 => if (field.type == .i64) {
            stats.null_count = try r.readI64();
        } else try r.skipField(field.type),
        4 => if (field.type == .i64) {
            stats.distinct_count = try r.readI64();
        } else try r.skipField(field.type),
        5 => if (field.type == .binary) {
            stats.max_value = try r.readBinary();
        } else try r.skipField(field.type),
        6 => if (field.type == .binary) {
            stats.min_value = try r.readBinary();
        } else try r.skipField(field.type),
        7 => if (field.isBool()) {
            stats.is_max_value_exact = field.boolValue();
        } else try r.skipField(field.type),
        8 => if (field.isBool()) {
            stats.is_min_value_exact = field.boolValue();
        } else try r.skipField(field.type),
        9 => if (field.type == .i64) {
            stats.nan_count = try r.readI64();
        } else try r.skipField(field.type),
        else => try r.skipField(field.type),
    };
    return stats;
}

fn parseKeyValues(allocator: std.mem.Allocator, r: *thrift.Reader) Error![]KeyValue {
    const list = try r.readListBegin();
    if (list.elem != .@"struct") return error.InvalidThrift;
    const pairs = try allocator.alloc(KeyValue, list.len);
    for (pairs) |*pair| {
        try r.enter();
        defer r.depth -= 1;
        var key: ?[]const u8 = null;
        var value: ?[]const u8 = null;
        var last: i16 = 0;
        while (try r.readFieldBegin(&last)) |field| switch (field.id) {
            1 => if (field.type == .binary) {
                key = try r.readBinary();
            } else try r.skipField(field.type),
            2 => if (field.type == .binary) {
                value = try r.readBinary();
            } else try r.skipField(field.type),
            else => try r.skipField(field.type),
        };
        pair.* = .{ .key = key orelse return error.InvalidThrift, .value = value };
    }
    return pairs;
}

fn parseColumnOrders(allocator: std.mem.Allocator, r: *thrift.Reader) Error![]ColumnOrder {
    const list = try r.readListBegin();
    if (list.elem != .@"struct") return error.InvalidThrift;
    const orders = try allocator.alloc(ColumnOrder, list.len);
    errdefer allocator.free(orders);
    for (orders) |*order| {
        try r.enter();
        defer r.depth -= 1;
        // A union holds exactly one member. An unknown member id is kept as
        // `unrecognized`; a known id must be an empty struct.
        order.* = .unrecognized;
        var members: usize = 0;
        var last: i16 = 0;
        while (try r.readFieldBegin(&last)) |field| {
            members += 1;
            if (members > 1) return error.InvalidThrift;
            if (field.type == .@"struct") {
                order.* = switch (field.id) {
                    1 => .type_defined,
                    2 => .ieee_754_total,
                    3 => .int96_timestamp,
                    else => .unrecognized,
                };
            } else if (field.id >= 1 and field.id <= 3) return error.InvalidThrift;
            try r.skipField(field.type);
        }
        if (members == 0) return error.InvalidThrift;
    }
    return orders;
}

/// One data page of a column chunk, from its OffsetIndex.
pub const PageLocation = struct {
    /// Absolute file offset of the page header.
    offset: i64,
    compressed_size: i32,
    /// Index within the row group of the page's first row.
    first_row: i64,
};

/// The ColumnIndex of a chunk, with one entry per data page. The bounds
/// borrow from the index bytes.
pub const ColumnIndex = struct {
    null_pages: []const bool,
    min_values: []const []const u8,
    max_values: []const []const u8,
    null_counts: ?[]const i64 = null,
};

/// Parses an OffsetIndex. Pages must start at non-decreasing rows, the first at row 0.
pub fn parseOffsetIndex(allocator: std.mem.Allocator, bytes: []const u8) Error![]PageLocation {
    var r = thrift.Reader.init(bytes);
    var locations: ?[]PageLocation = null;
    errdefer if (locations) |items| allocator.free(items);
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .list) {
            if (locations != null) return error.InvalidThrift;
            const list = try r.readListBegin();
            if (list.elem != .@"struct") return error.InvalidThrift;
            const items = try allocator.alloc(PageLocation, list.len);
            locations = items;
            for (items) |*location| location.* = try parsePageLocation(&r);
        } else try r.skipField(field.type),
        else => try r.skipField(field.type),
    };
    const items = locations orelse return error.InvalidMetadata;
    var previous: i64 = 0;
    for (items, 0..) |location, i| {
        if (location.offset < 0 or location.compressed_size < 0) return error.InvalidMetadata;
        if (i == 0 and location.first_row != 0) return error.InvalidMetadata;
        if (location.first_row < previous) return error.InvalidMetadata;
        previous = location.first_row;
    }
    return items;
}

fn parsePageLocation(r: *thrift.Reader) Error!PageLocation {
    try r.enter();
    defer r.depth -= 1;
    var offset: ?i64 = null;
    var size: ?i32 = null;
    var first_row: ?i64 = null;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .i64) {
            offset = try r.readI64();
        } else try r.skipField(field.type),
        2 => if (field.type == .i32) {
            size = try r.readI32();
        } else try r.skipField(field.type),
        3 => if (field.type == .i64) {
            first_row = try r.readI64();
        } else try r.skipField(field.type),
        else => try r.skipField(field.type),
    };
    return .{
        .offset = offset orelse return error.InvalidThrift,
        .compressed_size = size orelse return error.InvalidThrift,
        .first_row = first_row orelse return error.InvalidThrift,
    };
}

/// Parses a ColumnIndex. The three page lists must have one entry per page;
/// `null_counts` is optional and must match when present.
pub fn parseColumnIndex(allocator: std.mem.Allocator, bytes: []const u8) Error!ColumnIndex {
    var r = thrift.Reader.init(bytes);
    var index: ColumnIndex = .{ .null_pages = &.{}, .min_values = &.{}, .max_values = &.{} };
    var seen_nulls = false;
    var seen_min = false;
    var seen_max = false;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .list) {
            if (seen_nulls) return error.InvalidThrift;
            const list = try r.readListBegin();
            const flags = try allocator.alloc(bool, list.len);
            for (flags) |*flag| {
                if (list.elem != .bool_true and list.elem != .bool_false) return error.InvalidThrift;
                // A bool list element is 1 for true and 2 for false, but the
                // Go Thrift library writes 0 for false, so both mean false.
                flag.* = switch (try r.readByte()) {
                    1 => true,
                    0, 2 => false,
                    else => return error.InvalidThrift,
                };
            }
            index.null_pages = flags;
            seen_nulls = true;
        } else try r.skipField(field.type),
        2 => if (field.type == .list) {
            if (seen_min) return error.InvalidThrift;
            index.min_values = try parseBinaryList(allocator, &r);
            seen_min = true;
        } else try r.skipField(field.type),
        3 => if (field.type == .list) {
            if (seen_max) return error.InvalidThrift;
            index.max_values = try parseBinaryList(allocator, &r);
            seen_max = true;
        } else try r.skipField(field.type),
        5 => if (field.type == .list) {
            const list = try r.readListBegin();
            if (list.elem != .i64) return error.InvalidThrift;
            const counts = try allocator.alloc(i64, list.len);
            for (counts) |*count| count.* = try r.readI64();
            index.null_counts = counts;
        } else try r.skipField(field.type),
        else => try r.skipField(field.type),
    };
    if (!seen_nulls or !seen_min or !seen_max) return error.InvalidMetadata;
    const pages = index.null_pages.len;
    if (index.min_values.len != pages or index.max_values.len != pages) return error.InvalidMetadata;
    if (index.null_counts) |counts| if (counts.len != pages) return error.InvalidMetadata;
    return index;
}

fn parseBinaryList(allocator: std.mem.Allocator, r: *thrift.Reader) Error![]const []const u8 {
    const list = try r.readListBegin();
    if (list.elem != .binary) return error.InvalidThrift;
    const items = try allocator.alloc([]const u8, list.len);
    for (items) |*item| item.* = try r.readBinary();
    return items;
}

test "[edge] - [column index]: reads 0 and 2 as false in the null_pages list" {
    // Compact protocol, hand-built. Field 1 null_pages: list of 3 bools,
    // written 0 (as the Go Thrift library writes false), 1, and 2. Fields 2
    // and 3 min_values and max_values: lists of 3 binaries "a", "", "c" and
    // "b", "", "d". Then stop.
    const bytes = [_]u8{
        0x19, 0x31, 0x00, 0x01, 0x02,
        0x19, 0x38, 0x01, 'a',  0x00,
        0x01, 'c',  0x19, 0x38, 0x01,
        'b',  0x00, 0x01, 'd',  0x00,
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const index = try parseColumnIndex(arena.allocator(), &bytes);
    try std.testing.expectEqualSlices(bool, &.{ false, true, false }, index.null_pages);
    try std.testing.expectEqualStrings("c", index.min_values[2]);
    try std.testing.expectEqualStrings("d", index.max_values[2]);
}

test "[failure] - [column index]: rejects a null_pages flag that is not a bool" {
    const bytes = [_]u8{ 0x19, 0x11, 0x03, 0x19, 0x18, 0x00, 0x19, 0x18, 0x00, 0x00 };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectError(error.InvalidThrift, parseColumnIndex(arena.allocator(), &bytes));
}

test "[failure] - [column metadata]: flags a path_in_schema that differs from the schema" {
    // INT32, path_in_schema ["y"], uncompressed, 2 values, 10 compressed
    // bytes at offset 4. The schema leaf path is ["x"].
    const bytes = [_]u8{ 0x15, 0x02, 0x29, 0x18, 0x01, 'y', 0x15, 0x00, 0x16, 0x04, 0x26, 0x14, 0x26, 0x08, 0x00 };
    var r = thrift.Reader.init(&bytes);
    var chunk: ColumnChunk = .{};
    const path = [_][]const u8{"x"};
    try parseColumnMetaData(&r, &chunk, &path);
    try std.testing.expect(chunk.path_mismatch);
}

test "[unit] - [column metadata]: accepts a path_in_schema that matches the schema" {
    const bytes = [_]u8{ 0x15, 0x02, 0x29, 0x18, 0x01, 'y', 0x15, 0x00, 0x16, 0x04, 0x26, 0x14, 0x26, 0x08, 0x00 };
    var r = thrift.Reader.init(&bytes);
    var chunk: ColumnChunk = .{};
    const path = [_][]const u8{"y"};
    try parseColumnMetaData(&r, &chunk, &path);
    try std.testing.expect(!chunk.path_mismatch);
}

test "[failure] - [schema element]: rejects an unknown repetition type" {
    // INT32 type, repetition -64 (field 3, zigzag 127), name "x".
    var r = thrift.Reader.init(&.{ 0x15, 0x02, 0x25, 0x7f, 0x18, 0x01, 'x', 0x00 });
    try std.testing.expectError(error.InvalidSchema, parseSchemaElement(&r));
}

test "[unit] - [column order]: reads a union with one member" {
    // One element: a union whose only member is TYPE_ORDER (field 1).
    var r = thrift.Reader.init(&.{ 0x1c, 0x1c, 0x00, 0x00 });
    const orders = try parseColumnOrders(std.testing.allocator, &r);
    defer std.testing.allocator.free(orders);
    try std.testing.expectEqual(ColumnOrder.type_defined, orders[0]);
}

test "[failure] - [column order]: rejects a union with two members" {
    // TYPE_ORDER (field 1) and field 2, both empty structs.
    var r = thrift.Reader.init(&.{ 0x1c, 0x1c, 0x00, 0x1c, 0x00, 0x00 });
    try std.testing.expectError(error.InvalidThrift, parseColumnOrders(std.testing.allocator, &r));
}

test "[failure] - [column order]: rejects an empty union" {
    var r = thrift.Reader.init(&.{ 0x1c, 0x00 });
    try std.testing.expectError(error.InvalidThrift, parseColumnOrders(std.testing.allocator, &r));
}

test "[failure] - [column order]: rejects a known member with a scalar type" {
    // TYPE_ORDER written as an i32 (field 1, wire type 5).
    var r = thrift.Reader.init(&.{ 0x1c, 0x15, 0x00, 0x00 });
    try std.testing.expectError(error.InvalidThrift, parseColumnOrders(std.testing.allocator, &r));
}

test "[failure] - [schema element]: rejects a known field with the wrong wire type" {
    // INT32 type, repetition written as an empty binary (field 3, wire type 8), name "x".
    var r = thrift.Reader.init(&.{ 0x15, 0x02, 0x28, 0x00, 0x18, 0x01, 'x', 0x00 });
    try std.testing.expectError(error.InvalidThrift, parseSchemaElement(&r));
}

test "[failure] - [file metadata]: rejects a version written as a bool" {
    // Field 1 (version) with wire type bool_false: the footer's first field is damaged.
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectError(error.InvalidThrift, parse(arena.allocator(), &.{ 0x12, 0x00 }, .{}));
}

test "[failure] - [file metadata]: rejects created_by written as an i64" {
    // Field 6 (created_by) with wire type i64 and the value 0.
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectError(error.InvalidThrift, parse(arena.allocator(), &.{ 0x66, 0x00, 0x00 }, .{}));
}

test "[unit] - [schema element]: skips an unknown field id" {
    // INT32 type, required, name "x", then field 11 (not defined by the
    // format) as an i32 with value 1.
    var r = thrift.Reader.init(&.{ 0x15, 0x02, 0x25, 0x00, 0x18, 0x01, 'x', 0x75, 0x02, 0x00 });
    const node = try parseSchemaElement(&r);
    try std.testing.expectEqualStrings("x", node.name);
    try std.testing.expectEqual(PhysicalType.int32, node.physical_type.?);
    try std.testing.expectEqual(Repetition.required, node.repetition.?);
    try std.testing.expectEqual(@as(usize, 0), r.remaining());
}

test "[failure] - [logical type]: rejects a union with two members" {
    // STRING (field 1) and MAP (field 2), both empty structs.
    var two_members = thrift.Reader.init(&.{ 0x1c, 0x00, 0x1c, 0x00, 0x00 });
    try std.testing.expectError(error.InvalidThrift, parseLogicalType(&two_members));
    // Member 1 as a binary instead of a struct.
    var scalar_member = thrift.Reader.init(&.{ 0x18, 0x00, 0x00 });
    try std.testing.expectError(error.InvalidThrift, parseLogicalType(&scalar_member));
}

test "[failure] - [logical type]: rejects an empty union" {
    var r = thrift.Reader.init(&.{0x00});
    try std.testing.expectError(error.InvalidThrift, parseLogicalType(&r));
}

test "[failure] - [logical type]: rejects an unknown scalar field alongside a member" {
    // The empty STRING member (field 1), then an i32 field 9 that is not a
    // member id: two fields set.
    var r = thrift.Reader.init(&.{ 0x1c, 0x00, 0x85, 0x00, 0x00 });
    try std.testing.expectError(error.InvalidThrift, parseLogicalType(&r));
}

test "[failure] - [time unit]: rejects an empty union" {
    var r = thrift.Reader.init(&.{0x00});
    try std.testing.expectError(error.InvalidThrift, parseTimeUnit(&r));
}

test "[failure] - [time unit]: rejects a union with two members" {
    // MILLIS (field 1) and MICROS (field 2), both empty structs.
    var r = thrift.Reader.init(&.{ 0x1c, 0x00, 0x1c, 0x00, 0x00 });
    try std.testing.expectError(error.InvalidThrift, parseTimeUnit(&r));
}

/// A footer that opens with version 1, a root named `s` over one INT32 leaf
/// `x`, and 0 rows with no row groups. A test appends the fields after
/// `row_groups` (field 4), then the footer's stop byte.
const footer_prefix = [_]u8{
    0x15, 0x02, // version 1
    0x19, 0x2c, // schema: two elements
    0x48, 0x01, 's', 0x15, 0x02, 0x00, // root group with one child
    0x15, 0x02, 0x25, 0x00, 0x18, 0x01, 'x', 0x00, // INT32, required, "x"
    0x16, 0x00, // num_rows 0
    0x19, 0x0c, // row_groups: none
};

test "[unit] - [file metadata]: reads key-value pairs with and without a value" {
    // Two pairs: ("k", "v") and ("j") with no value.
    const footer = footer_prefix ++ [_]u8{
        0x19, 0x2c, // key_value_metadata: two elements
        0x18, 0x01, 'k', 0x18, 0x01, 'v', 0x00, // ("k", "v")
        0x18, 0x01, 'j', 0x00, // ("j")
    } ++ [_]u8{0x00};
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const meta = try parse(arena.allocator(), &footer, .{});
    try std.testing.expectEqual(@as(usize, 2), meta.key_value_metadata.len);
    try std.testing.expectEqualStrings("k", meta.key_value_metadata[0].key);
    try std.testing.expectEqualStrings("v", meta.key_value_metadata[0].value.?);
    try std.testing.expectEqualStrings("j", meta.key_value_metadata[1].key);
    try std.testing.expect(meta.key_value_metadata[1].value == null);
}

test "[failure] - [file metadata]: rejects a key-value pair without a key" {
    // One element with a value (field 2) and no key (field 1).
    const footer = footer_prefix ++ [_]u8{ 0x19, 0x1c, 0x28, 0x01, 'v', 0x00, 0x00 };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectError(error.InvalidThrift, parse(arena.allocator(), &footer, .{}));
}

test "[unit] - [file metadata]: an encryption algorithm marks the footer encrypted" {
    // Field 8 is an EncryptionAlgorithm union whose member AES_GCM_V1 is empty.
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const encrypted = footer_prefix ++ [_]u8{ 0x4c, 0x1c, 0x00, 0x00, 0x00 };
    const plain = footer_prefix ++ [_]u8{0x00};
    try std.testing.expect((try parse(arena.allocator(), &encrypted, .{})).encrypted);
    try std.testing.expect(!(try parse(arena.allocator(), &plain, .{})).encrypted);
}

test "[unit] - [column metadata]: crypto metadata marks a chunk encrypted without plaintext metadata" {
    // Field 8 holds a ColumnCryptoMetaData union whose member is empty.
    const path = [_][]const u8{"x"};
    var r = thrift.Reader.init(&.{ 0x8c, 0x1c, 0x00, 0x00, 0x00 });
    const chunk = try parseColumnChunk(&r, &path);
    try std.testing.expect(chunk.encrypted);
    try std.testing.expect(!chunk.has_metadata);
    try std.testing.expectEqual(@as(usize, 0), r.remaining());
}

test "[unit] - [column metadata]: encrypted column metadata marks a chunk encrypted" {
    // Field 9 (encrypted_column_metadata) is a binary of three bytes.
    const path = [_][]const u8{"x"};
    var r = thrift.Reader.init(&.{ 0x98, 0x03, 'a', 'b', 'c', 0x00 });
    const chunk = try parseColumnChunk(&r, &path);
    try std.testing.expect(chunk.encrypted);
    try std.testing.expect(!chunk.has_metadata);
    try std.testing.expectEqual(@as(usize, 0), r.remaining());
}

test "[failure] - [column metadata]: rejects a chunk field with the wrong wire type" {
    // Each case writes one chunk field with an i32 where its format needs another type.
    const path = [_][]const u8{"x"};
    const cases = [_][]const u8{
        &.{ 0x15, 0x00, 0x00 }, // file_path (1)
        &.{ 0x35, 0x00, 0x00 }, // meta_data (3)
        &.{ 0x05, 0x10, 0x00, 0x00 }, // crypto_metadata (8)
        &.{ 0x05, 0x12, 0x00, 0x00 }, // encrypted_column_metadata (9)
    };
    for (cases) |bytes| {
        var r = thrift.Reader.init(bytes);
        try std.testing.expectError(error.InvalidThrift, parseColumnChunk(&r, &path));
    }
}

test "[failure] - [row group]: rejects a row group field with the wrong wire type" {
    // A one-element list whose element has columns (1) or num_rows (3) of the wrong type.
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const cases = [_][]const u8{
        &.{ 0x1c, 0x15, 0x00, 0x00 }, // columns as i32
        &.{ 0x1c, 0x38, 'x', 0x00 }, // num_rows as binary
    };
    for (cases) |bytes| {
        var r = thrift.Reader.init(bytes);
        try std.testing.expectError(error.InvalidThrift, parseRowGroups(arena.allocator(), &r, &.{}));
    }
}

test "[unit] - [logical type]: reads the UUID, JSON, BSON, VARIANT, GEOMETRY, and GEOGRAPHY members" {
    // Each union member is one field of the LogicalType struct.
    var r = thrift.Reader.init(&.{ 0xec, 0x00, 0x00 });
    try std.testing.expect(std.meta.activeTag(try parseLogicalType(&r)) == .uuid);
    r = thrift.Reader.init(&.{ 0xcc, 0x00, 0x00 });
    try std.testing.expect(std.meta.activeTag(try parseLogicalType(&r)) == .json);
    r = thrift.Reader.init(&.{ 0xdc, 0x00, 0x00 });
    try std.testing.expect(std.meta.activeTag(try parseLogicalType(&r)) == .bson);
    // VARIANT (16) carries version 1; field ids past 15 use the long header.
    r = thrift.Reader.init(&.{ 0x0c, 0x20, 0x13, 0x01, 0x00, 0x00 });
    switch (try parseLogicalType(&r)) {
        .variant => |version| try std.testing.expectEqual(@as(?i8, 1), version),
        else => return error.TestUnexpectedResult,
    }
    // GEOMETRY (17) carries its crs.
    r = thrift.Reader.init(&.{ 0x0c, 0x22, 0x18, 0x03, 'a', 'b', 'c', 0x00, 0x00 });
    switch (try parseLogicalType(&r)) {
        .geometry => |crs| try std.testing.expectEqualStrings("abc", crs.?),
        else => return error.TestUnexpectedResult,
    }
    // GEOGRAPHY (18) carries its crs and an edge interpolation algorithm (THOMAS = 2).
    r = thrift.Reader.init(&.{ 0x0c, 0x24, 0x18, 0x01, 'x', 0x15, 0x04, 0x00, 0x00 });
    switch (try parseLogicalType(&r)) {
        .geography => |geography| {
            try std.testing.expectEqualStrings("x", geography.crs.?);
            try std.testing.expectEqual(@as(?i32, 2), geography.algorithm);
        },
        else => return error.TestUnexpectedResult,
    }
    try std.testing.expectEqual(@as(usize, 0), r.remaining());
}

test "[unit] - [column metadata]: skips the key-value pairs of a column chunk" {
    // INT32 with 4 values; key_value_metadata (8) holds one pair ("k", "v"), then data_page_offset (9).
    const path = [_][]const u8{"x"};
    var r = thrift.Reader.init(&.{
        0x15, 0x02, // type: INT32
        0x29, 0x18, 0x01, 'x', // path_in_schema: ["x"]
        0x15, 0x00, // codec: UNCOMPRESSED
        0x16, 0x08, // num_values: 4
        0x16, 0x08, // total_uncompressed_size: 4
        0x16, 0x08, // total_compressed_size: 4
        0x19, 0x1c, 0x18, 0x01, 'k', 0x18, 0x01, 'v', 0x00, // key_value_metadata
        0x16, 0x00, // data_page_offset: 0
        0x00,
    });
    var chunk: ColumnChunk = .{};
    try parseColumnMetaData(&r, &chunk, &path);
    try std.testing.expectEqual(@as(i64, 4), chunk.num_values);
    try std.testing.expectEqual(@as(usize, 0), r.remaining());
}
