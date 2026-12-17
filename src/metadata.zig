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
    var r: thrift.Reader = .{ .bytes = footer };
    var groups_before_schema: ?thrift.Reader = null;
    var fields = try r.readStruct(.@"struct");
    while (try fields.next()) |field| switch (field.id) {
        1 => meta.version = try r.value(i32, field),
        2 => {
            const list = try r.readList(field.type);
            if (list.elem != .@"struct") return error.InvalidThrift;
            if (list.len == 0) return error.InvalidSchema;
            if (list.len > limits.max_schema_elements) return error.MetadataTooLarge;
            meta.schema = try allocator.alloc(SchemaNode, list.len);
            for (meta.schema) |*node| node.* = try parseSchemaElement(&r, list.elem);
            meta.columns = try buildColumns(allocator, meta.schema, limits);
        },
        3 => if (try r.value(i64, field) < 0) return error.InvalidMetadata,
        4 => if (meta.schema.len == 0) {
            groups_before_schema = r;
            try r.skipField(field.type);
        } else {
            meta.row_groups = try parseRowGroups(allocator, &r, field.type, meta.columns);
        },
        5 => meta.key_value_metadata = try parseKeyValues(allocator, &r, field.type),
        6 => meta.created_by = try r.value([]const u8, field),
        7 => meta.column_orders = try parseColumnOrders(allocator, &r, field.type),
        8 => {
            if (field.type != .@"struct") return error.InvalidThrift;
            meta.encrypted = true;
            try r.skipField(field.type);
        },
        else => try r.skipField(field.type),
    };
    if (!fields.saw(&.{ 2, 3, 4 })) return error.InvalidMetadata;
    if (groups_before_schema) |*groups| meta.row_groups = try parseRowGroups(allocator, groups, .list, meta.columns);
    for (meta.row_groups) |group| {
        if (group.columns.len != meta.columns.len) return error.InvalidMetadata;
        meta.num_rows = std.math.add(i64, meta.num_rows, group.num_rows) catch return error.InvalidMetadata;
    }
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

fn parseSchemaElement(r: *thrift.Reader, given: thrift.Type) Error!SchemaNode {
    var node: SchemaNode = .{ .name = "" };
    var fields = try r.readStruct(given);
    while (try fields.next()) |field| switch (field.id) {
        1 => node.physical_type = try r.value(PhysicalType, field),
        2 => node.type_length = try r.value(i32, field),
        3 => switch (try r.value(Repetition, field)) {
            .required, .optional, .repeated => |repetition| node.repetition = repetition,
            _ => return error.InvalidSchema,
        },
        4 => node.name = try r.value([]const u8, field),
        5 => node.num_children = std.math.cast(u32, try r.value(i32, field)) orelse return error.InvalidSchema,
        6 => node.converted_type = try r.value(ConvertedType, field),
        7 => node.scale = try r.value(i32, field),
        8 => node.precision = try r.value(i32, field),
        9 => node.field_id = try r.optional(i32, field),
        10 => node.logical_type = try parseLogicalType(r, field.type),
        else => try r.skipField(field.type),
    };
    if (!fields.saw(&.{4})) return error.InvalidThrift;
    return node;
}

fn parseLogicalType(r: *thrift.Reader, given: thrift.Type) Error!LogicalType {
    var members = try r.readStruct(given);
    const member = try members.next() orelse return error.InvalidThrift;
    const kind = member.type;
    const result: LogicalType = switch (member.id) {
        1 => try annotation(r, kind, .string),
        2 => try annotation(r, kind, .map),
        3 => try annotation(r, kind, .list),
        4 => try annotation(r, kind, .@"enum"),
        5 => .{ .decimal = try parseDecimal(r, kind) },
        6 => try annotation(r, kind, .date),
        7 => .{ .time = try parseTime(r, kind) },
        8 => .{ .timestamp = try parseTime(r, kind) },
        10 => .{ .integer = try parseInteger(r, kind) },
        11 => try annotation(r, kind, .unknown),
        12 => try annotation(r, kind, .json),
        13 => try annotation(r, kind, .bson),
        14 => try annotation(r, kind, .uuid),
        15 => try annotation(r, kind, .float16),
        16 => .{ .variant = try onlyField(r, kind, i8) },
        17 => .{ .geometry = try onlyField(r, kind, []const u8) },
        18 => .{ .geography = try parseGeography(r, kind) },
        19 => try annotation(r, kind, .file),
        else => try annotation(r, kind, .{ .unrecognized = member.id }),
    };
    if (try members.next() != null) return error.InvalidThrift;
    return result;
}

fn annotation(r: *thrift.Reader, given: thrift.Type, result: LogicalType) Error!LogicalType {
    if (given != .@"struct") return error.InvalidThrift;
    try r.skipField(given);
    return result;
}

fn onlyField(r: *thrift.Reader, given: thrift.Type, comptime T: type) Error!?T {
    var result: ?T = null;
    var fields = try r.readStruct(given);
    while (try fields.next()) |field| {
        if (field.id == 1) result = try r.value(T, field) else try r.skipField(field.type);
    }
    return result;
}

fn parseDecimal(r: *thrift.Reader, given: thrift.Type) Error!Decimal {
    var decimal: Decimal = undefined;
    var fields = try r.readStruct(given);
    while (try fields.next()) |field| switch (field.id) {
        1 => decimal.scale = try r.value(i32, field),
        2 => decimal.precision = try r.value(i32, field),
        else => try r.skipField(field.type),
    };
    return if (fields.saw(&.{ 1, 2 })) decimal else error.InvalidThrift;
}

fn parseTime(r: *thrift.Reader, given: thrift.Type) Error!Time {
    var time: Time = undefined;
    var fields = try r.readStruct(given);
    while (try fields.next()) |field| switch (field.id) {
        1 => time.adjusted_to_utc = try r.value(bool, field),
        2 => time.unit = try parseTimeUnit(r, field.type),
        else => try r.skipField(field.type),
    };
    return if (fields.saw(&.{ 1, 2 })) time else error.InvalidThrift;
}

fn parseTimeUnit(r: *thrift.Reader, given: thrift.Type) Error!TimeUnit {
    var members = try r.readStruct(given);
    const member = try members.next() orelse return error.InvalidThrift;
    const unit: TimeUnit = switch (member.id) {
        1 => .millis,
        2 => .micros,
        3 => .nanos,
        else => return error.InvalidThrift,
    };
    if (member.type != .@"struct") return error.InvalidThrift;
    try r.skipField(member.type);
    if (try members.next() != null) return error.InvalidThrift;
    return unit;
}

fn parseInteger(r: *thrift.Reader, given: thrift.Type) Error!Integer {
    var integer: Integer = undefined;
    var fields = try r.readStruct(given);
    while (try fields.next()) |field| switch (field.id) {
        1 => integer.bit_width = @bitCast(try r.value(i8, field)),
        2 => integer.signed = try r.value(bool, field),
        else => try r.skipField(field.type),
    };
    if (!fields.saw(&.{ 1, 2 })) return error.InvalidThrift;
    return switch (integer.bit_width) {
        8, 16, 32, 64 => integer,
        else => error.InvalidSchema,
    };
}

fn parseGeography(r: *thrift.Reader, given: thrift.Type) Error!Geography {
    var geography: Geography = .{ .crs = null, .algorithm = null };
    var fields = try r.readStruct(given);
    while (try fields.next()) |field| switch (field.id) {
        1 => geography.crs = try r.value([]const u8, field),
        2 => geography.algorithm = try r.value(i32, field),
        else => try r.skipField(field.type),
    };
    return geography;
}

pub fn buildColumns(allocator: std.mem.Allocator, nodes: []const SchemaNode, limits: Limits) Error![]Column {
    const Group = struct { remaining: u32, def: u16, rep: u16 };

    var leaf_count: usize = 0;
    for (nodes[1..]) |node| leaf_count += @intFromBool(!node.isGroup());
    const columns = try allocator.alloc(Column, leaf_count);
    const levels = @as(usize, limits.max_nesting) + 1;
    const open = try allocator.alloc(Group, levels);
    const names = try allocator.alloc([]const u8, levels);
    const lists = try allocator.alloc(u16, levels);

    var depth: usize = 0;
    open[0] = .{ .remaining = nodes[0].num_children, .def = 0, .rep = 0 };
    var filled: usize = 0;
    for (nodes[1..], 1..) |node, index| {
        while (open[depth].remaining == 0) : (depth -= 1) if (depth == 0) return error.InvalidSchema;
        open[depth].remaining -= 1;
        if (depth == limits.max_nesting) return error.SchemaTooDeep;
        names[depth] = node.name;
        var def = open[depth].def;
        var rep = open[depth].rep;
        switch (node.repetition orelse return error.InvalidSchema) {
            .required => {},
            .optional => def += 1,
            .repeated => {
                def += 1;
                lists[rep] = def;
                rep += 1;
            },
            _ => return error.InvalidSchema,
        }
        if (node.isGroup()) {
            depth += 1;
            open[depth] = .{ .remaining = node.num_children, .def = def, .rep = rep };
            continue;
        }
        const physical_type = node.physical_type orelse return error.InvalidSchema;
        const type_length = node.type_length orelse 0;
        if (physical_type == .fixed_len_byte_array and type_length <= 0) return error.InvalidSchema;
        columns[filled] = .{
            .node = @intCast(index),
            .path = try allocator.dupe([]const u8, names[0 .. depth + 1]),
            .physical_type = physical_type,
            .type_length = type_length,
            .max_definition_level = def,
            .max_repetition_level = rep,
            .element_definition_level = if (rep > 0) lists[rep - 1] else 0,
            .list_definition_levels = try allocator.dupe(u16, lists[0..rep]),
        };
        filled += 1;
    }
    for (open[0 .. depth + 1]) |group| if (group.remaining != 0) return error.InvalidSchema;
    return columns;
}

// --- Row groups and column chunks ---

fn parseRowGroups(allocator: std.mem.Allocator, r: *thrift.Reader, given: thrift.Type, columns: []const Column) Error![]RowGroup {
    const list = try r.readList(given);
    const groups = try allocator.alloc(RowGroup, list.len);
    for (groups) |*group| group.* = try parseRowGroup(allocator, r, list.elem, columns);
    return groups;
}

fn parseSortingColumns(allocator: std.mem.Allocator, r: *thrift.Reader, given: thrift.Type, column_count: usize) Error![]SortingColumn {
    const list = try r.readList(given);
    const sorting = try allocator.alloc(SortingColumn, list.len);
    for (sorting) |*entry| {
        var fields = try r.readStruct(list.elem);
        while (try fields.next()) |field| switch (field.id) {
            1 => entry.column = std.math.cast(usize, try r.value(i32, field)) orelse return error.InvalidMetadata,
            2 => entry.descending = try r.value(bool, field),
            3 => entry.nulls_first = try r.value(bool, field),
            else => try r.skipField(field.type),
        };
        if (!fields.saw(&.{ 1, 2, 3 })) return error.InvalidThrift;
        if (entry.column >= column_count) return error.InvalidMetadata;
    }
    return sorting;
}

fn parseRowGroup(allocator: std.mem.Allocator, r: *thrift.Reader, given: thrift.Type, columns: []const Column) Error!RowGroup {
    var group: RowGroup = .{ .num_rows = 0, .total_byte_size = 0, .columns = &.{} };
    var fields = try r.readStruct(given);
    while (try fields.next()) |field| switch (field.id) {
        1 => {
            const list = try r.readList(field.type);
            if (list.len != columns.len) return error.InvalidMetadata;
            group.columns = try allocator.alloc(ColumnMetaData, list.len);
            for (group.columns, columns) |*chunk, column| chunk.* = try parseColumnChunk(r, list.elem, column.path);
        },
        2 => group.total_byte_size = try r.optional(i64, field) orelse 0,
        3 => group.num_rows = try r.value(i64, field),
        4 => if (field.type == .list) {
            group.sorting_columns = try parseSortingColumns(allocator, r, field.type, columns.len);
        } else try r.skipField(field.type),
        5 => group.file_offset = try r.optional(i64, field),
        6 => group.total_compressed_size = try r.optional(i64, field),
        7 => group.ordinal = try r.optional(i16, field),
        else => try r.skipField(field.type),
    };
    if (!fields.saw(&.{ 1, 3 }) or group.num_rows < 0) return error.InvalidMetadata;
    return group;
}

fn parseColumnChunk(r: *thrift.Reader, given: thrift.Type, path: []const []const u8) Error!ColumnMetaData {
    var chunk: ColumnMetaData = .{};
    var offset_index: ?i64 = null;
    var offset_index_length: ?i32 = null;
    var column_index: ?i64 = null;
    var column_index_length: ?i32 = null;
    var fields = try r.readStruct(given);
    while (try fields.next()) |field| switch (field.id) {
        1 => chunk.file_path = try r.value([]const u8, field),
        3 => {
            try parseColumnMetaData(r, field.type, &chunk, path);
            chunk.has_metadata = true;
        },
        4 => offset_index = try r.optional(i64, field),
        5 => offset_index_length = try r.optional(i32, field),
        6 => column_index = try r.optional(i64, field),
        7 => column_index_length = try r.optional(i32, field),
        8, 9 => {
            if (field.type != @as(thrift.Type, if (field.id == 8) .@"struct" else .binary)) return error.InvalidThrift;
            chunk.encrypted = true;
            try r.skipField(field.type);
        },
        else => try r.skipField(field.type),
    };
    chunk.offset_index = indexLocation(offset_index, offset_index_length);
    chunk.column_index = indexLocation(column_index, column_index_length);
    return chunk;
}

fn indexLocation(offset: ?i64, length: ?i32) ?IndexLocation {
    return .{ .offset = offset orelse return null, .length = length orelse return null };
}

fn parseColumnMetaData(r: *thrift.Reader, given: thrift.Type, chunk: *ColumnMetaData, path: []const []const u8) Error!void {
    var fields = try r.readStruct(given);
    while (try fields.next()) |field| switch (field.id) {
        1 => chunk.physical_type = try r.value(PhysicalType, field),
        2 => {
            const list = try r.readList(field.type);
            for (0..list.len) |_| {
                if (list.elem == .i32) chunk.encodings.add(compat.enumFromInt(Encoding, try r.readInt(i32))) else try r.skipElement(list.elem);
            }
        },
        3 => {
            const list = try r.readList(field.type);
            if (list.elem != .binary) return error.InvalidThrift;
            chunk.path_mismatch = list.len != path.len;
            for (0..list.len) |i| {
                const name = try r.readBinary();
                if (i < path.len and !std.mem.eql(u8, name, path[i])) chunk.path_mismatch = true;
            }
        },
        4 => chunk.codec = try r.value(Codec, field),
        5 => chunk.num_values = try r.value(i64, field),
        6 => chunk.total_uncompressed_size = try r.value(i64, field),
        7 => chunk.total_compressed_size = try r.value(i64, field),
        9 => chunk.data_page_offset = try r.value(i64, field),
        10 => chunk.index_page_offset = try r.optional(i64, field),
        11 => chunk.dictionary_page_offset = try r.value(i64, field),
        12 => if (field.type == .@"struct") {
            chunk.statistics = try parseStatistics(r, field.type);
        } else try r.skipField(field.type),
        14 => chunk.bloom_filter_offset = try r.optional(i64, field),
        15 => chunk.bloom_filter_length = try r.optional(i32, field),
        else => try r.skipField(field.type),
    };
    if (!fields.saw(&.{ 1, 4, 5, 7, 9 })) return error.InvalidMetadata;
    if (chunk.num_values > 0 and chunk.total_compressed_size == 0) return error.InvalidMetadata;
}

fn parseStatistics(r: *thrift.Reader, given: thrift.Type) thrift.Error!Statistics {
    var stats: Statistics = .{};
    var fields = try r.readStruct(given);
    while (try fields.next()) |field| switch (field.id) {
        1 => stats.max_deprecated = try r.optional([]const u8, field),
        2 => stats.min_deprecated = try r.optional([]const u8, field),
        3 => stats.null_count = try r.optional(i64, field),
        4 => stats.distinct_count = try r.optional(i64, field),
        5 => stats.max_value = try r.optional([]const u8, field),
        6 => stats.min_value = try r.optional([]const u8, field),
        7 => stats.is_max_value_exact = try r.optional(bool, field),
        8 => stats.is_min_value_exact = try r.optional(bool, field),
        9 => stats.nan_count = try r.optional(i64, field),
        else => try r.skipField(field.type),
    };
    return stats;
}

fn parseKeyValues(allocator: std.mem.Allocator, r: *thrift.Reader, given: thrift.Type) Error![]KeyValue {
    const list = try r.readList(given);
    const pairs = try allocator.alloc(KeyValue, list.len);
    for (pairs) |*pair| {
        pair.value = null;
        var fields = try r.readStruct(list.elem);
        while (try fields.next()) |field| switch (field.id) {
            1 => pair.key = try r.value([]const u8, field),
            2 => pair.value = try r.optional([]const u8, field),
            else => try r.skipField(field.type),
        };
        if (!fields.saw(&.{1})) return error.InvalidThrift;
    }
    return pairs;
}

fn parseColumnOrders(allocator: std.mem.Allocator, r: *thrift.Reader, given: thrift.Type) Error![]ColumnOrder {
    const list = try r.readList(given);
    const orders = try allocator.alloc(ColumnOrder, list.len);
    errdefer allocator.free(orders);
    for (orders) |*order| {
        var members = try r.readStruct(list.elem);
        const member = try members.next() orelse return error.InvalidThrift;
        order.* = switch (member.id) {
            1 => .type_defined,
            2 => .ieee_754_total,
            3 => .int96_timestamp,
            else => .unrecognized,
        };
        if (order.* != .unrecognized and member.type != .@"struct") return error.InvalidThrift;
        try r.skipField(member.type);
        if (try members.next() != null) return error.InvalidThrift;
    }
    return orders;
}

// --- Page headers ---

pub const PageType = enum(i32) {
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

const PageError = error{ InvalidThrift, CorruptPage, Truncated };

pub fn parsePageHeader(bytes: []const u8) PageError!struct { header: PageHeader, len: usize } {
    var r: thrift.Reader = .{ .bytes = bytes };
    var header: PageHeader = .{ .page_type = .data_page, .uncompressed_size = 0, .compressed_size = 0 };
    var fields = try r.readStruct(.@"struct");
    while (try fields.next()) |field| switch (field.id) {
        1 => header.page_type = try r.value(PageType, field),
        2 => header.uncompressed_size = try r.size(field),
        3 => header.compressed_size = try r.size(field),
        4 => header.crc = @bitCast(try r.value(i32, field)),
        5 => header.data = try parseDataPage(&r, field.type),
        7 => header.dictionary = try parseDictionaryPage(&r, field.type),
        8 => header.data_v2 = try parseDataPageV2(&r, field.type),
        else => try r.skipField(field.type),
    };
    if (!fields.saw(&.{ 1, 2, 3 })) return error.InvalidThrift;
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

fn parseDataPage(r: *thrift.Reader, given: thrift.Type) thrift.Error!DataPage {
    var page: DataPage = undefined;
    var fields = try r.readStruct(given);
    while (try fields.next()) |field| switch (field.id) {
        1 => page.num_values = try r.size(field),
        2 => page.encoding = try r.value(Encoding, field),
        3 => page.definition_level_encoding = try r.value(Encoding, field),
        4 => page.repetition_level_encoding = try r.value(Encoding, field),
        else => try r.skipField(field.type),
    };
    return if (fields.saw(&.{ 1, 2, 3, 4 })) page else error.InvalidThrift;
}

fn parseDataPageV2(r: *thrift.Reader, given: thrift.Type) thrift.Error!DataPageV2 {
    var page: DataPageV2 = undefined;
    page.is_compressed = true;
    var fields = try r.readStruct(given);
    while (try fields.next()) |field| switch (field.id) {
        1 => page.num_values = try r.size(field),
        2 => page.num_nulls = try r.size(field),
        3 => page.num_rows = try r.size(field),
        4 => page.encoding = try r.value(Encoding, field),
        5 => page.definition_levels_byte_length = try r.size(field),
        6 => page.repetition_levels_byte_length = try r.size(field),
        7 => page.is_compressed = try r.value(bool, field),
        else => try r.skipField(field.type),
    };
    return if (fields.saw(&.{ 1, 2, 3, 4, 5, 6 })) page else error.InvalidThrift;
}

fn parseDictionaryPage(r: *thrift.Reader, given: thrift.Type) thrift.Error!DictionaryPage {
    var page: DictionaryPage = undefined;
    var fields = try r.readStruct(given);
    while (try fields.next()) |field| switch (field.id) {
        1 => page.num_values = try r.size(field),
        2 => page.encoding = try r.value(Encoding, field),
        else => try r.skipField(field.type),
    };
    return if (fields.saw(&.{ 1, 2 })) page else error.InvalidThrift;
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
    var r: thrift.Reader = .{ .bytes = bytes };
    var locations: ?[]PageLocation = null;
    errdefer if (locations) |items| allocator.free(items);
    var fields = try r.readStruct(.@"struct");
    while (try fields.next()) |field| switch (field.id) {
        1 => {
            if (locations != null) return error.InvalidThrift;
            const list = try r.readList(field.type);
            locations = try allocator.alloc(PageLocation, list.len);
            for (locations.?) |*location| location.* = try parsePageLocation(&r, list.elem);
        },
        else => try r.skipField(field.type),
    };
    const items = locations orelse return error.InvalidMetadata;
    var previous: i64 = 0;
    for (items, 0..) |location, i| {
        if (location.offset < 0 or location.compressed_size < 0 or location.first_row < previous) return error.InvalidMetadata;
        if (i == 0 and location.first_row != 0) return error.InvalidMetadata;
        previous = location.first_row;
    }
    return items;
}

fn parsePageLocation(r: *thrift.Reader, given: thrift.Type) Error!PageLocation {
    var location: PageLocation = undefined;
    var fields = try r.readStruct(given);
    while (try fields.next()) |field| switch (field.id) {
        1 => location.offset = try r.value(i64, field),
        2 => location.compressed_size = try r.value(i32, field),
        3 => location.first_row = try r.value(i64, field),
        else => try r.skipField(field.type),
    };
    return if (fields.saw(&.{ 1, 2, 3 })) location else error.InvalidThrift;
}

pub fn parseColumnIndex(allocator: std.mem.Allocator, bytes: []const u8) Error!ColumnIndex {
    var r: thrift.Reader = .{ .bytes = bytes };
    var index: ColumnIndex = .{ .null_pages = &.{}, .min_values = &.{}, .max_values = &.{} };
    var fields = try r.readStruct(.@"struct");
    while (try fields.next()) |field| switch (field.id) {
        1 => index.null_pages = try parseBools(allocator, &r, field.type),
        2 => index.min_values = try parseBinaries(allocator, &r, field.type),
        3 => index.max_values = try parseBinaries(allocator, &r, field.type),
        5 => if (field.type == .list) {
            const list = try r.readList(field.type);
            if (list.elem != .i64) return error.InvalidThrift;
            const counts = try allocator.alloc(i64, list.len);
            for (counts) |*count| count.* = try r.readInt(i64);
            index.null_counts = counts;
        } else try r.skipField(field.type),
        else => try r.skipField(field.type),
    };
    if (!fields.saw(&.{ 1, 2, 3 })) return error.InvalidMetadata;
    const pages = index.null_pages.len;
    if (index.min_values.len != pages or index.max_values.len != pages) return error.InvalidMetadata;
    if (index.null_counts) |counts| if (counts.len != pages) return error.InvalidMetadata;
    return index;
}

fn parseBools(allocator: std.mem.Allocator, r: *thrift.Reader, given: thrift.Type) Error![]const bool {
    const true_byte = 1;
    const false_byte = 2;
    const false_byte_of_go = 0;
    const list = try r.readList(given);
    const flags = try allocator.alloc(bool, list.len);
    for (flags) |*flag| {
        if (list.elem != .bool_true and list.elem != .bool_false) return error.InvalidThrift;
        flag.* = switch (try r.readByte()) {
            true_byte => true,
            false_byte, false_byte_of_go => false,
            else => return error.InvalidThrift,
        };
    }
    return flags;
}

fn parseBinaries(allocator: std.mem.Allocator, r: *thrift.Reader, given: thrift.Type) Error![]const []const u8 {
    const list = try r.readList(given);
    if (list.elem != .binary) return error.InvalidThrift;
    const items = try allocator.alloc([]const u8, list.len);
    for (items) |*item| item.* = try r.readBinary();
    return items;
}

// --- Tests ---

const Written = struct {
    type: thrift.Type,
    bytes: []const u8,

    fn reader(value: Written) thrift.Reader {
        return .{ .bytes = value.bytes };
    }
};

fn varint(comptime value: u64) []const u8 {
    return if (value < 0x80) &.{value} else .{value & 0x7f | 0x80} ++ varint(value >> 7);
}

inline fn long(comptime value: i64) Written {
    return comptime .{ .type = .i64, .bytes = varint(@bitCast(value << 1 ^ value >> 63)) };
}

fn written(comptime value: anytype) Written {
    return switch (@TypeOf(value)) {
        Written => value,
        bool => .{ .type = if (value) .bool_true else .bool_false, .bytes = "" },
        i8 => .{ .type = .i8, .bytes = &.{@bitCast(value)} },
        comptime_int => .{ .type = .i32, .bytes = long(value).bytes },
        else => .{ .type = .binary, .bytes = varint(value.len) ++ value },
    };
}

inline fn fieldsOf(comptime fields: anytype) Written {
    return comptime blk: {
        var bytes: []const u8 = "";
        var last = 0;
        for (fields) |field| {
            const value = written(field[1]);
            const kind: u8 = compat.enumToInt(value.type);
            const step = field[0] - last;
            bytes = bytes ++ (if (step < 16) .{step << 4 | kind} else .{kind} ++ long(field[0]).bytes) ++ value.bytes;
            last = field[0];
        }
        const whole = bytes ++ "\x00";
        break :blk .{ .type = .@"struct", .bytes = whole };
    };
}

inline fn listOf(comptime elem: thrift.Type, comptime items: anytype) Written {
    return comptime blk: {
        var bytes: []const u8 = &.{items.len << 4 | @as(u8, compat.enumToInt(elem))};
        for (items) |item| bytes = bytes ++ written(item).bytes;
        const whole = bytes;
        break :blk .{ .type = .list, .bytes = whole };
    };
}

const empty = fieldsOf(.{});

test "[unit] - [column metadata]: the path of a chunk is compared with that of its leaf" {
    const chunk_of_y = fieldsOf(.{ .{ 1, 1 }, .{ 3, listOf(.binary, .{"y"}) }, .{ 4, 0 }, .{ 5, long(2) }, .{ 7, long(10) }, .{ 9, long(4) } });
    for ([_][]const u8{ "x", "y" }, [_]bool{ true, false }) |leaf, mismatch| {
        var r = chunk_of_y.reader();
        var chunk: ColumnMetaData = .{};
        try parseColumnMetaData(&r, .@"struct", &chunk, &.{leaf});
        try std.testing.expectEqual(mismatch, chunk.path_mismatch);
    }
}

test "[failure] - [schema element]: rejects an unknown repetition and a repetition that is no number" {
    var unknown = fieldsOf(.{ .{ 1, 1 }, .{ 3, -64 }, .{ 4, "x" } }).reader();
    try std.testing.expectError(error.InvalidSchema, parseSchemaElement(&unknown, .@"struct"));
    var text = fieldsOf(.{ .{ 1, 1 }, .{ 3, "" }, .{ 4, "x" } }).reader();
    try std.testing.expectError(error.InvalidThrift, parseSchemaElement(&text, .@"struct"));
}

test "[unit] - [schema element]: skips an unknown field id" {
    var r = fieldsOf(.{ .{ 1, 1 }, .{ 3, 0 }, .{ 4, "x" }, .{ 11, 1 } }).reader();
    const node = try parseSchemaElement(&r, .@"struct");
    try std.testing.expectEqualStrings("x", node.name);
    try std.testing.expectEqual(PhysicalType.int32, node.physical_type.?);
    try std.testing.expectEqual(Repetition.required, node.repetition.?);
    try std.testing.expectEqual(@as(usize, 0), r.remaining());
}

test "[unit] - [column order]: reads a union with one member" {
    var r = listOf(.@"struct", .{fieldsOf(.{.{ 1, empty }})}).reader();
    const orders = try parseColumnOrders(std.testing.allocator, &r, .list);
    defer std.testing.allocator.free(orders);
    try std.testing.expectEqual(ColumnOrder.type_defined, orders[0]);
}

test "[failure] - [column order]: rejects a union with no member, with two, and with a number for a member" {
    inline for (.{ empty, fieldsOf(.{ .{ 1, empty }, .{ 2, empty } }), fieldsOf(.{.{ 1, 0 }}) }) |order| {
        var r = listOf(.@"struct", .{order}).reader();
        try std.testing.expectError(error.InvalidThrift, parseColumnOrders(std.testing.allocator, &r, .list));
    }
}

test "[failure] - [logical type]: rejects a union with no member, with two, and with text for a member" {
    const unknown_id = 9;
    inline for (.{
        empty,
        fieldsOf(.{ .{ 1, empty }, .{ 2, empty } }),
        fieldsOf(.{ .{ 1, empty }, .{ unknown_id, 0 } }),
        fieldsOf(.{.{ 1, "" }}),
    }) |annotated| {
        var r = annotated.reader();
        try std.testing.expectError(error.InvalidThrift, parseLogicalType(&r, .@"struct"));
    }
}

test "[failure] - [time unit]: rejects a union with no member and with two" {
    inline for (.{ empty, fieldsOf(.{ .{ 1, empty }, .{ 2, empty } }) }) |unit| {
        var r = unit.reader();
        try std.testing.expectError(error.InvalidThrift, parseTimeUnit(&r, .@"struct"));
    }
}

test "[unit] - [logical type]: reads the UUID, JSON, BSON, VARIANT, GEOMETRY, and GEOGRAPHY members" {
    inline for (.{
        .{ fieldsOf(.{.{ 14, empty }}), LogicalType.uuid },
        .{ fieldsOf(.{.{ 12, empty }}), LogicalType.json },
        .{ fieldsOf(.{.{ 13, empty }}), LogicalType.bson },
        .{ fieldsOf(.{.{ 16, fieldsOf(.{.{ 1, @as(i8, 1) }}) }}), LogicalType{ .variant = 1 } },
        .{ fieldsOf(.{.{ 17, fieldsOf(.{.{ 1, "abc" }}) }}), LogicalType{ .geometry = "abc" } },
        .{ fieldsOf(.{.{ 18, fieldsOf(.{ .{ 1, "x" }, .{ 2, 2 } }) }}), LogicalType{ .geography = .{ .crs = "x", .algorithm = 2 } } },
    }) |case| {
        var r = case[0].reader();
        try std.testing.expectEqualDeep(case[1], try parseLogicalType(&r, .@"struct"));
        try std.testing.expectEqual(@as(usize, 0), r.remaining());
    }
}

const root_element = fieldsOf(.{ .{ 4, "s" }, .{ 5, 1 } });
const leaf_element = fieldsOf(.{ .{ 1, 1 }, .{ 3, 0 }, .{ 4, "x" } });
const footer_without_groups = .{ .{ 1, 1 }, .{ 2, listOf(.@"struct", .{ root_element, leaf_element }) }, .{ 3, long(0) } };
const footer_without_rows = footer_without_groups ++ .{.{ 4, listOf(.@"struct", .{}) }};

fn parseFooter(arena: *std.heap.ArenaAllocator, comptime fields: anytype) Error!FileMetaData {
    return parse(arena.allocator(), fieldsOf(fields).bytes, .{});
}

test "[failure] - [file metadata]: rejects known fields of the wrong type" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const version_as_flag = .{.{ 1, false }};
    const created_by_as_number = .{.{ 6, long(0) }};
    try std.testing.expectError(error.InvalidThrift, parseFooter(&arena, version_as_flag));
    try std.testing.expectError(error.InvalidThrift, parseFooter(&arena, created_by_as_number));
}

test "[unit] - [file metadata]: reads key-value pairs with and without a value" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const pairs = listOf(.@"struct", .{ fieldsOf(.{ .{ 1, "k" }, .{ 2, "v" } }), fieldsOf(.{.{ 1, "j" }}) });
    const meta = try parseFooter(&arena, footer_without_rows ++ .{.{ 5, pairs }});
    try std.testing.expectEqualDeep(&[_]KeyValue{ .{ .key = "k", .value = "v" }, .{ .key = "j", .value = null } }, meta.key_value_metadata);
}

test "[edge] - [file metadata]: an empty list may name any element type" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const meta = try parseFooter(&arena, footer_without_groups ++ .{ .{ 4, listOf(.stop, .{}) }, .{ 5, listOf(.i32, .{}) } });
    try std.testing.expectEqual(@as(usize, 0), meta.row_groups.len);
    try std.testing.expectEqual(@as(usize, 0), meta.key_value_metadata.len);
    try std.testing.expectError(error.InvalidThrift, parseFooter(&arena, footer_without_groups ++ .{.{ 4, listOf(.i32, .{1}) }}));
}

test "[failure] - [file metadata]: rejects a key-value pair without a key" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const value_alone = listOf(.@"struct", .{fieldsOf(.{.{ 2, "v" }})});
    try std.testing.expectError(error.InvalidThrift, parseFooter(&arena, footer_without_rows ++ .{.{ 5, value_alone }}));
}

test "[unit] - [file metadata]: an encryption algorithm marks the footer encrypted" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expect((try parseFooter(&arena, footer_without_rows ++ .{.{ 8, fieldsOf(.{.{ 1, empty }}) }})).encrypted);
    try std.testing.expect(!(try parseFooter(&arena, footer_without_rows)).encrypted);
}

test "[unit] - [column metadata]: a chunk with either kind of encrypted metadata is marked encrypted" {
    const crypto_metadata = fieldsOf(.{.{ 8, fieldsOf(.{.{ 1, empty }}) }});
    const encrypted_metadata = fieldsOf(.{.{ 9, "abc" }});
    inline for (.{ crypto_metadata, encrypted_metadata }) |chunk_bytes| {
        var r = chunk_bytes.reader();
        const chunk = try parseColumnChunk(&r, .@"struct", &.{"x"});
        try std.testing.expect(chunk.encrypted and !chunk.has_metadata);
        try std.testing.expectEqual(@as(usize, 0), r.remaining());
    }
}

test "[failure] - [column metadata]: rejects a chunk field with the wrong wire type" {
    const file_path = 1;
    const chunk_metadata = 3;
    const crypto_metadata = 8;
    const encrypted_metadata = 9;
    inline for (.{ file_path, chunk_metadata, crypto_metadata, encrypted_metadata }) |id| {
        var r = fieldsOf(.{.{ id, 0 }}).reader();
        try std.testing.expectError(error.InvalidThrift, parseColumnChunk(&r, .@"struct", &.{"x"}));
    }
}

test "[failure] - [row group]: rejects a row group without its columns or its row count, or with another type for them" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const no_columns = listOf(.@"struct", .{});
    var r = listOf(.@"struct", .{fieldsOf(.{ .{ 1, no_columns }, .{ 2, long(0) }, .{ 3, long(3) } })}).reader();
    try std.testing.expectEqual(@as(i64, 3), (try parseRowGroups(arena.allocator(), &r, .list, &.{}))[0].num_rows);
    inline for (.{
        .{ error.InvalidMetadata, .{ .{ 2, long(0) }, .{ 3, long(3) } } },
        .{ error.InvalidMetadata, .{ .{ 1, no_columns }, .{ 2, long(0) } } },
        .{ error.InvalidThrift, .{.{ 1, 0 }} },
        .{ error.InvalidThrift, .{ .{ 1, no_columns }, .{ 3, "x" } } },
    }) |case| {
        r = listOf(.@"struct", .{fieldsOf(case[1])}).reader();
        try std.testing.expectError(case[0], parseRowGroups(arena.allocator(), &r, .list, &.{}));
    }
}

test "[unit] - [column metadata]: skips the key-value pairs of a column chunk" {
    const pairs = listOf(.@"struct", .{fieldsOf(.{ .{ 1, "k" }, .{ 2, "v" } })});
    var r = fieldsOf(.{ .{ 1, 1 }, .{ 3, listOf(.binary, .{"x"}) }, .{ 4, 0 }, .{ 5, long(4) }, .{ 6, long(4) }, .{ 7, long(4) }, .{ 8, pairs }, .{ 9, long(0) } }).reader();
    var chunk: ColumnMetaData = .{};
    try parseColumnMetaData(&r, .@"struct", &chunk, &.{"x"});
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

const data_page = fieldsOf(.{ .{ 1, 2 }, .{ 2, 0 }, .{ 3, 3 }, .{ 4, 3 } });
const page_header = .{ .{ 1, 0 }, .{ 2, 3 }, .{ 3, 3 }, .{ 4, -1 }, .{ 5, data_page } };

test "[unit] - [page header]: parses a v1 data page header and leaves its payload after it" {
    const bytes = comptime fieldsOf(page_header).bytes ++ "abc";
    const parsed = try parsePageHeader(bytes);
    try std.testing.expectEqual(PageType.data_page, parsed.header.page_type);
    try std.testing.expectEqual(@as(u32, 3), parsed.header.compressed_size);
    try std.testing.expectEqual(@as(?u32, 0xffffffff), parsed.header.crc);
    try std.testing.expectEqual(@as(u32, 2), parsed.header.data.?.num_values);
    try std.testing.expectEqual(Encoding.plain, parsed.header.data.?.encoding);
    try std.testing.expectEqual(Encoding.rle, parsed.header.data.?.definition_level_encoding);
    try std.testing.expectEqualStrings("abc", bytes[parsed.len..]);
}

test "[failure] - [page header]: rejects damaged sizes, types, and a data page without its own header" {
    const levels_past_the_page = fieldsOf(.{ .{ 1, 2 }, .{ 2, 0 }, .{ 3, 2 }, .{ 4, 0 }, .{ 5, 3 }, .{ 6, 2 } });
    inline for (.{
        .{ error.InvalidThrift, .{ .{ 1, 0 }, .{ 2, 0 }, .{ 3, -1 } } },
        .{ error.InvalidThrift, .{ .{ 1, 0 }, .{ 2, 0 }, .{ 3, 0 } } },
        .{ error.InvalidThrift, .{ .{ 1, 0 }, .{ 2, "" }, .{ 3, 3 }, .{ 5, data_page } } },
        .{ error.InvalidThrift, .{ .{ 1, 0 }, .{ 2, 3 }, .{ 3, 3 }, .{ 5, 1 } } },
        .{ error.CorruptPage, .{ .{ 1, 3 }, .{ 2, 4 }, .{ 3, 4 }, .{ 8, levels_past_the_page } } },
    }) |case| try std.testing.expectError(case[0], parsePageHeader(fieldsOf(case[1]).bytes));
}

test "[unit] - [page header]: skips an unknown field id" {
    const header = comptime fieldsOf(page_header ++ .{.{ 9, 7 }}).bytes;
    const parsed = try parsePageHeader(header ++ "abc");
    try std.testing.expectEqual(@as(u32, 2), parsed.header.data.?.num_values);
    try std.testing.expectEqual(header.len, parsed.len);
}

test "[edge] - [column index]: a false flag may be written as 2 or 0, and any other number is refused" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const flags = Written{ .type = .list, .bytes = &.{ 0x31, 0, 1, 2 } };
    const index = try parseColumnIndex(arena.allocator(), fieldsOf(.{ .{ 1, flags }, .{ 2, listOf(.binary, .{ "a", "", "c" }) }, .{ 3, listOf(.binary, .{ "b", "", "d" }) } }).bytes);
    try std.testing.expectEqualSlices(bool, &.{ false, true, false }, index.null_pages);
    try std.testing.expectEqualStrings("c", index.min_values[2]);
    try std.testing.expectEqualStrings("d", index.max_values[2]);
    const no_flag = Written{ .type = .list, .bytes = &.{ 0x11, 3 } };
    const one_bound = listOf(.binary, .{""});
    try std.testing.expectError(error.InvalidThrift, parseColumnIndex(arena.allocator(), fieldsOf(.{ .{ 1, no_flag }, .{ 2, one_bound }, .{ 3, one_bound } }).bytes));
}
