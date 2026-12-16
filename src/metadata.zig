//! Parses what a file says about itself, all of it Thrift structs: the footer, the headers of
//! pages, and the page indexes of a column chunk.
//!
//! The tables of a footer come from the allocator given to `parse`, which has to be an arena, since
//! a failed parse frees nothing. Names, key-value pairs, and statistics borrow the footer's bytes,
//! and the bounds of a `ColumnIndex` those of the index.
//!
//! Sizes and counts are checked before anything is allocated or read by them. A known field of the
//! wrong type fails with `InvalidThrift`, except one that readers can do without, such as a
//! statistic, which counts as missing. Unknown fields are skipped, so files of later writers open.

const std = @import("std");

const codec = @import("codec.zig");
const compat = @import("compat.zig");
const memory = @import("memory.zig");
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

    pub fn fixedWidth(physical: PhysicalType, type_length: usize) ?usize {
        return switch (physical) {
            .int32, .float => 4,
            .int64, .double => 8,
            .int96 => 12,
            .fixed_len_byte_array => type_length,
            else => null,
        };
    }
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

    pub fn isGroup(node: SchemaNode) bool {
        return node.num_children > 0 or node.physical_type == null;
    }
};

pub const Column = struct {
    node: u32,
    path: []const []const u8,
    physical_type: PhysicalType,
    type_length: i32,
    max_definition_level: u16,
    max_repetition_level: u16,
    element_definition_level: u16,
    list_definition_levels: []const u16 = &.{},
};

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

pub const ColumnMetaData = struct {
    file_path: ?[]const u8 = null,
    has_metadata: bool = false,
    path_mismatch: bool = false,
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

pub const SortingColumn = struct {
    column: usize,
    descending: bool = false,
    nulls_first: bool = false,
};

pub const RowGroup = struct {
    num_rows: i64,
    total_byte_size: i64,
    file_offset: ?i64 = null,
    total_compressed_size: ?i64 = null,
    ordinal: ?i16 = null,
    columns: []ColumnMetaData,
    sorting_columns: []SortingColumn = &.{},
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
    encrypted: bool,
};

pub const Limits = struct {
    max_schema_elements: u32 = 1_000_000,
    max_nesting: u16 = 64,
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

pub fn parse(backing: std.mem.Allocator, footer: []const u8, limits: Limits) Error!FileMetaData {
    var budget: memory.Budget = .{ .used = 0, .limit = limits.max_metadata_bytes };
    var charged: memory.BudgetAllocator = .{ .backing = backing, .budget = &budget };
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
            if (list.len > limits.max_schema_elements) return error.MetadataTooLarge;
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
    var rows: i64 = 0;
    for (meta.row_groups) |group| {
        if (group.columns.len != meta.columns.len) return error.InvalidMetadata;
        rows = std.math.add(i64, rows, group.num_rows) catch return error.InvalidMetadata;
    }
    meta.num_rows = rows;
    return meta;
}

pub fn findColumn(columns: []const Column, dotted_path: []const u8) ?usize {
    for (columns, 0..) |column, index| {
        if (pathEquals(column.path, dotted_path)) return index;
    }
    return null;
}

pub fn pathEquals(path: []const []const u8, dotted: []const u8) bool {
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
        const lists = try allocator.alloc(u16, rep);
        if (rep > parent.rep) lists[parent.rep] = def;
        var above = depth;
        while (above > 0) : (above -= 1) {
            if (stack[above].rep > stack[above - 1].rep) lists[stack[above - 1].rep] = stack[above].def;
        }
        columns[column_index] = .{
            .node = @intCast(index),
            .path = try allocator.dupe([]const u8, names[0 .. depth + 1]),
            .physical_type = physical_type,
            .type_length = type_length,
            .max_definition_level = def,
            .max_repetition_level = rep,
            .element_definition_level = element_def,
            .list_definition_levels = lists,
        };
        column_index += 1;
    }
    for (stack[0 .. depth + 1]) |frame| {
        if (frame.remaining != 0) return error.InvalidSchema;
    }
    return columns;
}

fn structCount(r: *thrift.Reader) Error!u32 {
    const list = try r.readListBegin();
    if (list.len != 0 and list.elem != .@"struct") return error.InvalidThrift;
    return list.len;
}

// --- Row groups and column chunks ---

fn parseRowGroups(allocator: std.mem.Allocator, r: *thrift.Reader, columns: []const Column) Error![]RowGroup {
    const groups = try allocator.alloc(RowGroup, try structCount(r));
    for (groups) |*group| group.* = try parseRowGroup(allocator, r, columns);
    return groups;
}

fn parseSortingColumns(allocator: std.mem.Allocator, r: *thrift.Reader, column_count: usize) Error![]SortingColumn {
    const sorting = try allocator.alloc(SortingColumn, try structCount(r));
    for (sorting) |*entry| {
        try r.enter();
        defer r.depth -= 1;
        var column: ?i32 = null;
        var descending: ?bool = null;
        var nulls_first: ?bool = null;
        var last: i16 = 0;
        while (try r.readFieldBegin(&last)) |field| switch (field.id) {
            1 => if (field.type == .i32) {
                column = try r.readI32();
            } else return error.InvalidThrift,
            2 => switch (field.type) {
                .bool_true, .bool_false => descending = field.type == .bool_true,
                else => return error.InvalidThrift,
            },
            3 => switch (field.type) {
                .bool_true, .bool_false => nulls_first = field.type == .bool_true,
                else => return error.InvalidThrift,
            },
            else => try r.skipField(field.type),
        };
        entry.* = .{
            .column = std.math.cast(usize, column orelse return error.InvalidThrift) orelse return error.InvalidMetadata,
            .descending = descending orelse return error.InvalidThrift,
            .nulls_first = nulls_first orelse return error.InvalidThrift,
        };
        if (entry.column >= column_count) return error.InvalidMetadata;
    }
    return sorting;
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
            const chunks = try allocator.alloc(ColumnMetaData, list.len);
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
        4 => if (field.type == .list) {
            group.sorting_columns = try parseSortingColumns(allocator, r, columns.len);
        } else try r.skipField(field.type),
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

fn parseColumnChunk(r: *thrift.Reader, path: []const []const u8) Error!ColumnMetaData {
    try r.enter();
    defer r.depth -= 1;
    var chunk: ColumnMetaData = .{};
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

fn parseColumnMetaData(r: *thrift.Reader, chunk: *ColumnMetaData, path: []const []const u8) Error!void {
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
    if (chunk.num_values > 0 and chunk.total_compressed_size == 0) return error.InvalidMetadata;
}

fn parseStatistics(r: *thrift.Reader) thrift.Error!Statistics {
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
    const pairs = try allocator.alloc(KeyValue, try structCount(r));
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
    const orders = try allocator.alloc(ColumnOrder, try structCount(r));
    errdefer allocator.free(orders);
    for (orders) |*order| {
        try r.enter();
        defer r.depth -= 1;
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

// --- Page headers ---

const PageType = enum(i32) {
    data_page = 0,
    index_page = 1,
    dictionary_page = 2,
    data_page_v2 = 3,
    _,
};

const DataPage = struct {
    num_values: u32,
    encoding: Encoding,
    definition_level_encoding: Encoding,
    repetition_level_encoding: Encoding,
};

const DataPageV2 = struct {
    num_values: u32,
    num_nulls: u32,
    num_rows: u32,
    encoding: Encoding,
    definition_levels_byte_length: u32,
    repetition_levels_byte_length: u32,
    is_compressed: bool,
};

const DictionaryPage = struct {
    num_values: u32,
    encoding: Encoding,
};

pub const PageHeader = struct {
    page_type: PageType,
    uncompressed_size: u32,
    compressed_size: u32,
    crc: ?u32 = null,
    data: ?DataPage = null,
    data_v2: ?DataPageV2 = null,
    dictionary: ?DictionaryPage = null,

    pub fn valueCount(header: PageHeader) u32 {
        return switch (header.page_type) {
            .data_page => if (header.data) |info| info.num_values else 0,
            .data_page_v2 => if (header.data_v2) |info| info.num_values else 0,
            else => 0,
        };
    }
};

pub const Page = struct {
    header: PageHeader,
    payload: []const u8,
    offset: usize,
};

const PageError = error{ InvalidThrift, CorruptPage, Truncated };

pub fn parsePageHeader(bytes: []const u8) PageError!struct { header: PageHeader, len: usize } {
    var r = thrift.Reader.init(bytes);
    var header: PageHeader = .{ .page_type = .data_page, .uncompressed_size = 0, .compressed_size = 0 };
    var seen: u8 = 0;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .i32) {
            header.page_type = compat.enumFromInt(PageType, try r.readI32());
            seen |= 1;
        } else return error.InvalidThrift,
        2 => if (field.type == .i32) {
            header.uncompressed_size = try readSize(&r);
            seen |= 2;
        } else return error.InvalidThrift,
        3 => if (field.type == .i32) {
            header.compressed_size = try readSize(&r);
            seen |= 4;
        } else return error.InvalidThrift,
        4 => if (field.type == .i32) {
            header.crc = @bitCast(try r.readI32());
        } else return error.InvalidThrift,
        5 => if (field.type == .@"struct") {
            header.data = try parseDataPage(&r);
        } else return error.InvalidThrift,
        7 => if (field.type == .@"struct") {
            header.dictionary = try parseDictionaryPage(&r);
        } else return error.InvalidThrift,
        8 => if (field.type == .@"struct") {
            header.data_v2 = try parseDataPageV2(&r);
        } else return error.InvalidThrift,
        else => try r.skipField(field.type),
    };
    if (seen != 7) return error.InvalidThrift;
    switch (header.page_type) {
        .data_page => if (header.data == null) return error.InvalidThrift,
        .dictionary_page => if (header.dictionary == null) return error.InvalidThrift,
        .data_page_v2 => {
            const v2 = header.data_v2 orelse return error.InvalidThrift;
            const levels = @as(u64, v2.definition_levels_byte_length) + v2.repetition_levels_byte_length;
            if (levels > header.compressed_size or levels > header.uncompressed_size) return error.CorruptPage;
            if (v2.num_nulls > v2.num_values or v2.num_rows > v2.num_values) return error.CorruptPage;
        },
        else => {},
    }
    return .{ .header = header, .len = r.pos };
}

pub fn checksumMatches(header: PageHeader, payload: []const u8) bool {
    const expected = header.crc orelse return true;
    return codec.crc32(payload) == expected;
}

fn readSize(r: *thrift.Reader) thrift.Error!u32 {
    const size = try r.readI32();
    if (size < 0) return error.InvalidThrift;
    return @intCast(size);
}

fn parseDataPage(r: *thrift.Reader) thrift.Error!DataPage {
    try r.enter();
    defer r.depth -= 1;
    var page: DataPage = .{
        .num_values = 0,
        .encoding = .plain,
        .definition_level_encoding = .rle,
        .repetition_level_encoding = .rle,
    };
    var seen: u8 = 0;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .i32) {
            page.num_values = try readSize(r);
            seen |= 1;
        } else return error.InvalidThrift,
        2 => if (field.type == .i32) {
            page.encoding = compat.enumFromInt(Encoding, try r.readI32());
            seen |= 2;
        } else return error.InvalidThrift,
        3 => if (field.type == .i32) {
            page.definition_level_encoding = compat.enumFromInt(Encoding, try r.readI32());
            seen |= 4;
        } else return error.InvalidThrift,
        4 => if (field.type == .i32) {
            page.repetition_level_encoding = compat.enumFromInt(Encoding, try r.readI32());
            seen |= 8;
        } else return error.InvalidThrift,
        else => try r.skipField(field.type),
    };
    if (seen != 15) return error.InvalidThrift;
    return page;
}

fn parseDataPageV2(r: *thrift.Reader) thrift.Error!DataPageV2 {
    try r.enter();
    defer r.depth -= 1;
    var page: DataPageV2 = .{
        .num_values = 0,
        .num_nulls = 0,
        .num_rows = 0,
        .encoding = .plain,
        .definition_levels_byte_length = 0,
        .repetition_levels_byte_length = 0,
        .is_compressed = true,
    };
    var seen: u8 = 0;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .i32) {
            page.num_values = try readSize(r);
            seen |= 1;
        } else return error.InvalidThrift,
        2 => if (field.type == .i32) {
            page.num_nulls = try readSize(r);
            seen |= 2;
        } else return error.InvalidThrift,
        3 => if (field.type == .i32) {
            page.num_rows = try readSize(r);
            seen |= 4;
        } else return error.InvalidThrift,
        4 => if (field.type == .i32) {
            page.encoding = compat.enumFromInt(Encoding, try r.readI32());
            seen |= 8;
        } else return error.InvalidThrift,
        5 => if (field.type == .i32) {
            page.definition_levels_byte_length = try readSize(r);
            seen |= 16;
        } else return error.InvalidThrift,
        6 => if (field.type == .i32) {
            page.repetition_levels_byte_length = try readSize(r);
            seen |= 32;
        } else return error.InvalidThrift,
        7 => if (field.isBool()) {
            page.is_compressed = field.boolValue();
        } else return error.InvalidThrift,
        else => try r.skipField(field.type),
    };
    if (seen != 63) return error.InvalidThrift;
    return page;
}

fn parseDictionaryPage(r: *thrift.Reader) thrift.Error!DictionaryPage {
    try r.enter();
    defer r.depth -= 1;
    var page: DictionaryPage = .{ .num_values = 0, .encoding = .plain };
    var seen: u8 = 0;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .i32) {
            page.num_values = try readSize(r);
            seen |= 1;
        } else return error.InvalidThrift,
        2 => if (field.type == .i32) {
            page.encoding = compat.enumFromInt(Encoding, try r.readI32());
            seen |= 2;
        } else return error.InvalidThrift,
        else => try r.skipField(field.type),
    };
    if (seen != 3) return error.InvalidThrift;
    return page;
}

// --- Page indexes ---

pub const PageLocation = struct {
    offset: i64,
    compressed_size: i32,
    first_row: i64,
};

pub const ColumnIndex = struct {
    null_pages: []const bool,
    min_values: []const []const u8,
    max_values: []const []const u8,
    null_counts: ?[]const i64 = null,
};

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

// --- Tests ---

test "[failure] - [column metadata]: flags a path_in_schema that differs from the schema" {
    const bytes = [_]u8{ 0x15, 0x02, 0x29, 0x18, 0x01, 'y', 0x15, 0x00, 0x16, 0x04, 0x26, 0x14, 0x26, 0x08, 0x00 };
    var r = thrift.Reader.init(&bytes);
    var chunk: ColumnMetaData = .{};
    const path = [_][]const u8{"x"};
    try parseColumnMetaData(&r, &chunk, &path);
    try std.testing.expect(chunk.path_mismatch);
}

test "[unit] - [column metadata]: accepts a path_in_schema that matches the schema" {
    const bytes = [_]u8{ 0x15, 0x02, 0x29, 0x18, 0x01, 'y', 0x15, 0x00, 0x16, 0x04, 0x26, 0x14, 0x26, 0x08, 0x00 };
    var r = thrift.Reader.init(&bytes);
    var chunk: ColumnMetaData = .{};
    const path = [_][]const u8{"y"};
    try parseColumnMetaData(&r, &chunk, &path);
    try std.testing.expect(!chunk.path_mismatch);
}

test "[failure] - [schema element]: rejects an unknown repetition type" {
    var r = thrift.Reader.init(&.{ 0x15, 0x02, 0x25, 0x7f, 0x18, 0x01, 'x', 0x00 });
    try std.testing.expectError(error.InvalidSchema, parseSchemaElement(&r));
}

test "[unit] - [column order]: reads a union with one member" {
    var r = thrift.Reader.init(&.{ 0x1c, 0x1c, 0x00, 0x00 });
    const orders = try parseColumnOrders(std.testing.allocator, &r);
    defer std.testing.allocator.free(orders);
    try std.testing.expectEqual(ColumnOrder.type_defined, orders[0]);
}

test "[failure] - [column order]: rejects a union with two members" {
    var r = thrift.Reader.init(&.{ 0x1c, 0x1c, 0x00, 0x1c, 0x00, 0x00 });
    try std.testing.expectError(error.InvalidThrift, parseColumnOrders(std.testing.allocator, &r));
}

test "[failure] - [column order]: rejects an empty union" {
    var r = thrift.Reader.init(&.{ 0x1c, 0x00 });
    try std.testing.expectError(error.InvalidThrift, parseColumnOrders(std.testing.allocator, &r));
}

test "[failure] - [column order]: rejects a known member with a scalar type" {
    var r = thrift.Reader.init(&.{ 0x1c, 0x15, 0x00, 0x00 });
    try std.testing.expectError(error.InvalidThrift, parseColumnOrders(std.testing.allocator, &r));
}

test "[failure] - [schema element]: rejects a known field with the wrong wire type" {
    var r = thrift.Reader.init(&.{ 0x15, 0x02, 0x28, 0x00, 0x18, 0x01, 'x', 0x00 });
    try std.testing.expectError(error.InvalidThrift, parseSchemaElement(&r));
}

test "[failure] - [file metadata]: rejects a version written as a bool" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectError(error.InvalidThrift, parse(arena.allocator(), &.{ 0x12, 0x00 }, .{}));
}

test "[failure] - [file metadata]: rejects created_by written as an i64" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectError(error.InvalidThrift, parse(arena.allocator(), &.{ 0x66, 0x00, 0x00 }, .{}));
}

test "[unit] - [schema element]: skips an unknown field id" {
    var r = thrift.Reader.init(&.{ 0x15, 0x02, 0x25, 0x00, 0x18, 0x01, 'x', 0x75, 0x02, 0x00 });
    const node = try parseSchemaElement(&r);
    try std.testing.expectEqualStrings("x", node.name);
    try std.testing.expectEqual(PhysicalType.int32, node.physical_type.?);
    try std.testing.expectEqual(Repetition.required, node.repetition.?);
    try std.testing.expectEqual(@as(usize, 0), r.remaining());
}

test "[failure] - [logical type]: rejects a union with two members" {
    var two_members = thrift.Reader.init(&.{ 0x1c, 0x00, 0x1c, 0x00, 0x00 });
    try std.testing.expectError(error.InvalidThrift, parseLogicalType(&two_members));
    var scalar_member = thrift.Reader.init(&.{ 0x18, 0x00, 0x00 });
    try std.testing.expectError(error.InvalidThrift, parseLogicalType(&scalar_member));
}

test "[failure] - [logical type]: rejects an empty union" {
    var r = thrift.Reader.init(&.{0x00});
    try std.testing.expectError(error.InvalidThrift, parseLogicalType(&r));
}

test "[failure] - [logical type]: rejects an unknown scalar field alongside a member" {
    var r = thrift.Reader.init(&.{ 0x1c, 0x00, 0x85, 0x00, 0x00 });
    try std.testing.expectError(error.InvalidThrift, parseLogicalType(&r));
}

test "[failure] - [time unit]: rejects an empty union" {
    var r = thrift.Reader.init(&.{0x00});
    try std.testing.expectError(error.InvalidThrift, parseTimeUnit(&r));
}

test "[failure] - [time unit]: rejects a union with two members" {
    var r = thrift.Reader.init(&.{ 0x1c, 0x00, 0x1c, 0x00, 0x00 });
    try std.testing.expectError(error.InvalidThrift, parseTimeUnit(&r));
}

const footer_prefix = [_]u8{
    0x15, 0x02,
    0x19, 0x2c,
    0x48, 0x01,
    's',  0x15,
    0x02, 0x00,
    0x15, 0x02,
    0x25, 0x00,
    0x18, 0x01,
    'x',  0x00,
    0x16, 0x00,
    0x19, 0x0c,
};

test "[unit] - [file metadata]: reads key-value pairs with and without a value" {
    const footer = footer_prefix ++ [_]u8{
        0x19, 0x2c,
        0x18, 0x01,
        'k',  0x18,
        0x01, 'v',
        0x00, 0x18,
        0x01, 'j',
        0x00,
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

test "[edge] - [file metadata]: an empty list may name any element type" {
    const untyped = [_]u8{ 0x19, 0x00, 0x19, 0x05, 0x00 };
    const head = footer_prefix[0 .. footer_prefix.len - 2];
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const meta = try parse(arena.allocator(), head ++ untyped, .{});
    try std.testing.expectEqual(@as(usize, 0), meta.row_groups.len);
    try std.testing.expectEqual(@as(usize, 0), meta.key_value_metadata.len);
    try std.testing.expectError(error.InvalidThrift, parse(arena.allocator(), head ++ [_]u8{ 0x19, 0x15, 0x02, 0x00 }, .{}));
}

test "[failure] - [file metadata]: rejects a key-value pair without a key" {
    const footer = footer_prefix ++ [_]u8{ 0x19, 0x1c, 0x28, 0x01, 'v', 0x00, 0x00 };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectError(error.InvalidThrift, parse(arena.allocator(), &footer, .{}));
}

test "[unit] - [file metadata]: an encryption algorithm marks the footer encrypted" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const encrypted = footer_prefix ++ [_]u8{ 0x4c, 0x1c, 0x00, 0x00, 0x00 };
    const plain = footer_prefix ++ [_]u8{0x00};
    try std.testing.expect((try parse(arena.allocator(), &encrypted, .{})).encrypted);
    try std.testing.expect(!(try parse(arena.allocator(), &plain, .{})).encrypted);
}

test "[unit] - [column metadata]: crypto metadata marks a chunk encrypted without plaintext metadata" {
    const path = [_][]const u8{"x"};
    var r = thrift.Reader.init(&.{ 0x8c, 0x1c, 0x00, 0x00, 0x00 });
    const chunk = try parseColumnChunk(&r, &path);
    try std.testing.expect(chunk.encrypted);
    try std.testing.expect(!chunk.has_metadata);
    try std.testing.expectEqual(@as(usize, 0), r.remaining());
}

test "[unit] - [column metadata]: encrypted column metadata marks a chunk encrypted" {
    const path = [_][]const u8{"x"};
    var r = thrift.Reader.init(&.{ 0x98, 0x03, 'a', 'b', 'c', 0x00 });
    const chunk = try parseColumnChunk(&r, &path);
    try std.testing.expect(chunk.encrypted);
    try std.testing.expect(!chunk.has_metadata);
    try std.testing.expectEqual(@as(usize, 0), r.remaining());
}

test "[failure] - [column metadata]: rejects a chunk field with the wrong wire type" {
    const path = [_][]const u8{"x"};
    const cases = [_][]const u8{
        &.{ 0x15, 0x00, 0x00 },
        &.{ 0x35, 0x00, 0x00 },
        &.{ 0x05, 0x10, 0x00, 0x00 },
        &.{ 0x05, 0x12, 0x00, 0x00 },
    };
    for (cases) |bytes| {
        var r = thrift.Reader.init(bytes);
        try std.testing.expectError(error.InvalidThrift, parseColumnChunk(&r, &path));
    }
}

test "[failure] - [row group]: rejects a row group field with the wrong wire type" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const cases = [_][]const u8{
        &.{ 0x1c, 0x15, 0x00, 0x00 },
        &.{ 0x1c, 0x38, 'x', 0x00 },
    };
    for (cases) |bytes| {
        var r = thrift.Reader.init(bytes);
        try std.testing.expectError(error.InvalidThrift, parseRowGroups(arena.allocator(), &r, &.{}));
    }
}

test "[failure] - [row group]: rejects a row group without its columns or its row count" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var r = thrift.Reader.init(&.{ 0x1c, 0x19, 0x0c, 0x16, 0x00, 0x16, 0x06, 0x00 });
    try std.testing.expectEqual(@as(i64, 3), (try parseRowGroups(arena.allocator(), &r, &.{}))[0].num_rows);
    for ([_][]const u8{ &.{ 0x1c, 0x26, 0x00, 0x16, 0x06, 0x00 }, &.{ 0x1c, 0x19, 0x0c, 0x16, 0x00, 0x00 } }) |bytes| {
        r = thrift.Reader.init(bytes);
        try std.testing.expectError(error.InvalidMetadata, parseRowGroups(arena.allocator(), &r, &.{}));
    }
}

test "[unit] - [logical type]: reads the UUID, JSON, BSON, VARIANT, GEOMETRY, and GEOGRAPHY members" {
    var r = thrift.Reader.init(&.{ 0xec, 0x00, 0x00 });
    try std.testing.expect(std.meta.activeTag(try parseLogicalType(&r)) == .uuid);
    r = thrift.Reader.init(&.{ 0xcc, 0x00, 0x00 });
    try std.testing.expect(std.meta.activeTag(try parseLogicalType(&r)) == .json);
    r = thrift.Reader.init(&.{ 0xdc, 0x00, 0x00 });
    try std.testing.expect(std.meta.activeTag(try parseLogicalType(&r)) == .bson);
    r = thrift.Reader.init(&.{ 0x0c, 0x20, 0x13, 0x01, 0x00, 0x00 });
    switch (try parseLogicalType(&r)) {
        .variant => |version| try std.testing.expectEqual(@as(?i8, 1), version),
        else => return error.TestUnexpectedResult,
    }
    r = thrift.Reader.init(&.{ 0x0c, 0x22, 0x18, 0x03, 'a', 'b', 'c', 0x00, 0x00 });
    switch (try parseLogicalType(&r)) {
        .geometry => |crs| try std.testing.expectEqualStrings("abc", crs.?),
        else => return error.TestUnexpectedResult,
    }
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
    const path = [_][]const u8{"x"};
    var r = thrift.Reader.init(&.{
        0x15, 0x02,
        0x29, 0x18,
        0x01, 'x',
        0x15, 0x00,
        0x16, 0x08,
        0x16, 0x08,
        0x16, 0x08,
        0x19, 0x1c,
        0x18, 0x01,
        'k',  0x18,
        0x01, 'v',
        0x00, 0x16,
        0x00, 0x00,
    });
    var chunk: ColumnMetaData = .{};
    try parseColumnMetaData(&r, &chunk, &path);
    try std.testing.expectEqual(@as(i64, 4), chunk.num_values);
    try std.testing.expectEqual(@as(usize, 0), r.remaining());
}

test "[failure] - [schema]: refuses a nesting depth past the limit" {
    const root: SchemaNode = .{ .name = "schema", .num_children = 1 };
    const group: SchemaNode = .{ .name = "g", .num_children = 1, .repetition = .required };
    const leaf: SchemaNode = .{ .name = "x", .physical_type = .int32, .repetition = .required };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var shallow = [_]SchemaNode{root} ++ @as([63]SchemaNode, @splat(group)) ++ [_]SchemaNode{leaf};
    _ = try buildColumns(arena.allocator(), &shallow, .{});
    var deep = [_]SchemaNode{root} ++ @as([64]SchemaNode, @splat(group)) ++ [_]SchemaNode{leaf};
    try std.testing.expectError(error.SchemaTooDeep, buildColumns(arena.allocator(), &deep, .{}));
}

test "[unit] - [page header]: parses a v1 data page header and leaves its payload after it" {
    const bytes = [_]u8{ 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x15, 0x01, 0x1c, 0x15, 0x04, 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x00, 0x00, 'a', 'b', 'c' };
    const parsed = try parsePageHeader(&bytes);
    try std.testing.expectEqual(PageType.data_page, parsed.header.page_type);
    try std.testing.expectEqual(@as(u32, 3), parsed.header.compressed_size);
    try std.testing.expectEqual(@as(?u32, 0xffffffff), parsed.header.crc);
    try std.testing.expectEqual(@as(u32, 2), parsed.header.data.?.num_values);
    try std.testing.expectEqual(Encoding.plain, parsed.header.data.?.encoding);
    try std.testing.expectEqual(Encoding.rle, parsed.header.data.?.definition_level_encoding);
    try std.testing.expectEqualStrings("abc", bytes[parsed.len..]);
}

test "[failure] - [page header]: rejects negative sizes and oversized v2 level lengths" {
    const negative = [_]u8{ 0x15, 0x00, 0x15, 0x00, 0x15, 0x01, 0x00 };
    try std.testing.expectError(error.InvalidThrift, parsePageHeader(&negative));
    const v2 = [_]u8{ 0x15, 0x06, 0x15, 0x08, 0x15, 0x08, 0x5c, 0x15, 0x04, 0x15, 0x00, 0x15, 0x04, 0x15, 0x00, 0x15, 0x06, 0x15, 0x04, 0x00, 0x00 };
    try std.testing.expectError(error.CorruptPage, parsePageHeader(&v2));
    const missing = [_]u8{ 0x15, 0x00, 0x15, 0x00, 0x15, 0x00, 0x00 };
    try std.testing.expectError(error.InvalidThrift, parsePageHeader(&missing));
}

test "[failure] - [page header]: rejects a known field with the wrong wire type" {
    const binary_size = [_]u8{ 0x15, 0x00, 0x18, 0x00, 0x15, 0x06, 0x15, 0x01, 0x1c, 0x15, 0x04, 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x00, 0x00, 'a', 'b', 'c' };
    try std.testing.expectError(error.InvalidThrift, parsePageHeader(&binary_size));
    const struct_as_scalar = [_]u8{ 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x15, 0x01, 0x15, 0x02, 0x00, 'a', 'b', 'c' };
    try std.testing.expectError(error.InvalidThrift, parsePageHeader(&struct_as_scalar));
}

test "[unit] - [page header]: skips an unknown field id" {
    const bytes = [_]u8{ 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x15, 0x01, 0x1c, 0x15, 0x04, 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x00, 0x45, 0x0e, 0x00, 'a', 'b', 'c' };
    const parsed = try parsePageHeader(&bytes);
    try std.testing.expectEqual(@as(u32, 2), parsed.header.data.?.num_values);
    try std.testing.expectEqual(bytes.len - 3, parsed.len);
}

test "[edge] - [column index]: reads 0 and 2 as false in the null_pages list" {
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
