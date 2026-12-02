//! Arrow IPC metadata: the tables of messages, schemas, record batches,
//! dictionary batches, and footers, and the mapping between C Data format
//! strings and IPC types.
//!
//! A `Field` tree is the schema both directions share: the writer builds it
//! from a C Data schema, and the reader builds it from the schema message.
//! The names and zones of a decoded tree are copied into the arena that
//! `decodeFields` is given; the metadata they were read from may be freed.

const std = @import("std");
const flatbuffer = @import("flatbuffer.zig");
const compat = @import("../compat.zig");

/// The metadata version this writer emits: MetadataVersion V5.
pub const metadata_version = 4;
/// The oldest version the reader accepts: MetadataVersion V4.
pub const oldest_metadata_version = 3;

pub const TimeUnit = enum(u16) { second = 0, millisecond = 1, microsecond = 2, nanosecond = 3 };
pub const DateUnit = enum(u16) { day = 0, millisecond = 1 };
pub const Precision = enum(u16) { half = 0, single = 1, double = 2 };

/// The IPC `Type` union, by its numbers in Schema.fbs.
pub const TypeId = enum(u8) {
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

pub const Type = union(enum) {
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
pub const Dictionary = struct {
    id: i64,
    index: Type,
    ordered: bool,
};

pub const Field = struct {
    name: []const u8 = "",
    nullable: bool = false,
    type: Type,
    dictionary: ?Dictionary = null,
    children: []const Field = &.{},
};

pub const FormatError = error{ UnsupportedType, InvalidSchema };
pub const DecodeError = flatbuffer.ParseError || FormatError || error{OutOfMemory};

/// The C Data format string of a type, which is the type's name in the schema.
/// Dictionary fields use the index type's format, and their value type is the
/// dictionary schema.
pub fn formatOf(allocator: std.mem.Allocator, t: Type) error{OutOfMemory}![:0]u8 {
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
pub fn fromFormat(format: []const u8) FormatError!Type {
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
    const bits_text = parts.next();
    if (parts.next() != null) return error.InvalidSchema;
    const precision = std.fmt.parseInt(i32, precision_text, 10) catch return error.InvalidSchema;
    const scale = std.fmt.parseInt(i32, scale_text, 10) catch return error.InvalidSchema;
    const bits: i32 = if (bits_text) |text| blk: {
        if (std.mem.eql(u8, text, "256")) break :blk 256;
        if (std.mem.eql(u8, text, "128")) break :blk 128;
        return error.UnsupportedType;
    } else 128;
    const limit: i32 = if (bits == 256) 76 else 38;
    if (precision < 1 or precision > limit) return error.InvalidSchema;
    return .{ .decimal = .{ .precision = precision, .scale = scale, .bits = bits } };
}

// --- Writing ---

/// A record batch's nodes, buffers, and variadic buffer counts, as the message
/// names them. `codec` is the body compression, or null for none.
pub const Batch = struct {
    length: i64,
    nodes: []const FieldNode,
    buffers: []const BufferSpan,
    variadic: []const i64,
    codec: ?BodyCodec = null,
};

pub const FieldNode = struct { length: i64, null_count: i64 };
pub const BufferSpan = struct { offset: i64, length: i64 };

pub const BodyCodec = enum(u8) { lz4_frame = 0, zstd = 1 };

/// The IPC message header kinds, by their numbers in Message.fbs.
pub const HeaderKind = enum(u8) { none = 0, schema = 1, dictionary_batch = 2, record_batch = 3 };

const Written = struct { id: TypeId, mark: usize };

fn writeType(builder: *flatbuffer.Builder, t: Type) flatbuffer.BuildError!Written {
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
pub fn writeField(builder: *flatbuffer.Builder, field: Field) (flatbuffer.BuildError)!usize {
    const child_marks = try builder.allocator.alloc(usize, field.children.len);
    defer builder.allocator.free(child_marks);
    for (field.children, child_marks) |child, *mark| mark.* = try writeField(builder, child);
    const name = try builder.string(field.name);
    const type_table = try writeType(builder, field.type);
    const dictionary: flatbuffer.Value = if (field.dictionary) |dictionary| .{ .ref = try writeDictionaryEncoding(builder, dictionary) } else .none;
    const children: flatbuffer.Value = if (field.children.len == 0) .none else .{ .ref = try builder.referenceVector(child_marks) };
    return builder.table(&.{
        .{ .ref = name },
        .{ .u8 = @intFromBool(field.nullable) },
        .{ .u8 = compat.enumToInt(type_table.id) },
        .{ .ref = type_table.mark },
        dictionary,
        children,
    });
}

fn writeDictionaryEncoding(builder: *flatbuffer.Builder, dictionary: Dictionary) flatbuffer.BuildError!usize {
    const index = try writeType(builder, dictionary.index);
    return builder.table(&.{ .{ .i64 = dictionary.id }, .{ .ref = index.mark }, .{ .u8 = @intFromBool(dictionary.ordered) } });
}

/// Writes the batch table: length, nodes, buffers, the optional body
/// compression, and the variadic buffer counts.
fn writeBatch(builder: *flatbuffer.Builder, batch: Batch) flatbuffer.BuildError!usize {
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
    const compression: flatbuffer.Value = if (batch.codec) |codec| .{ .ref = try builder.table(&.{ .{ .u8 = compat.enumToInt(codec) }, .{ .u8 = 0 } }) } else .none;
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
pub const Block = struct {
    offset: i64,
    metadata_length: i32,
    body_length: i64,
};

/// The footer of an IPC file: the version, the schema, and the blocks of the
/// dictionary and record batch messages, owned by the caller.
pub fn footerBytes(allocator: std.mem.Allocator, fields: []const Field, dictionaries: []const Block, records: []const Block) ![]u8 {
    var builder = flatbuffer.Builder.init(allocator);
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
fn writeBlocks(builder: *flatbuffer.Builder, blocks: []const Block) flatbuffer.BuildError!usize {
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
pub const FooterView = struct {
    schema: flatbuffer.Table,
    dictionaries: flatbuffer.Vector,
    records: flatbuffer.Vector,

    pub fn decode(bytes: []const u8) DecodeError!FooterView {
        const root = try flatbuffer.Table.root(bytes);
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
    pub fn dictionary(self: FooterView, index: usize) flatbuffer.ParseError!Block {
        return blockAt(self.dictionaries, index);
    }

    /// The record batch block at `index`.
    pub fn record(self: FooterView, index: usize) flatbuffer.ParseError!Block {
        return blockAt(self.records, index);
    }
};

fn blockAt(vector: flatbuffer.Vector, index: usize) flatbuffer.ParseError!Block {
    const pos = try vector.at(index, 24);
    const bytes = vector.bytes;
    return .{
        .offset = std.mem.readInt(i64, bytes[pos..][0..8], .little),
        .metadata_length = std.mem.readInt(i32, bytes[pos + 8 ..][0..4], .little),
        .body_length = std.mem.readInt(i64, bytes[pos + 16 ..][0..8], .little),
    };
}

/// The bytes of a message's metadata, padded to eight bytes, owned by the caller.
pub fn writeMessage(allocator: std.mem.Allocator, header: HeaderKind, body_length: i64, build: anytype) ![]u8 {
    var builder = flatbuffer.Builder.init(allocator);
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
pub fn writeSchemaTable(builder: *flatbuffer.Builder, fields: []const Field) flatbuffer.BuildError!usize {
    const marks = try builder.allocator.alloc(usize, fields.len);
    defer builder.allocator.free(marks);
    for (fields, marks) |field, *mark| mark.* = try writeField(builder, field);
    const vector = try builder.referenceVector(marks);
    return builder.table(&.{ .none, .{ .ref = vector } });
}

/// The schema message: the top-level fields of a struct schema.
pub const SchemaHeader = struct {
    fields: []const Field,

    fn write(self: SchemaHeader, builder: *flatbuffer.Builder) flatbuffer.BuildError!usize {
        return writeSchemaTable(builder, self.fields);
    }
};

pub fn schemaMessage(allocator: std.mem.Allocator, fields: []const Field) ![]u8 {
    return writeMessage(allocator, .schema, 0, SchemaHeader{ .fields = fields });
}

/// A record batch message for a body of `body_length` bytes.
pub const RecordHeader = struct {
    batch: Batch,

    fn write(self: RecordHeader, builder: *flatbuffer.Builder) flatbuffer.BuildError!usize {
        return writeBatch(builder, self.batch);
    }
};

pub fn recordBatchMessage(allocator: std.mem.Allocator, batch: Batch, body_length: i64) ![]u8 {
    return writeMessage(allocator, .record_batch, body_length, RecordHeader{ .batch = batch });
}

/// A dictionary batch message: the entries of dictionary `id`, one column.
pub const DictionaryHeader = struct {
    id: i64,
    batch: Batch,

    fn write(self: DictionaryHeader, builder: *flatbuffer.Builder) flatbuffer.BuildError!usize {
        const data = try writeBatch(builder, self.batch);
        return builder.table(&.{ .{ .i64 = self.id }, .{ .ref = data }, .none });
    }
};

pub fn dictionaryBatchMessage(allocator: std.mem.Allocator, id: i64, batch: Batch, body_length: i64) ![]u8 {
    return writeMessage(allocator, .dictionary_batch, body_length, DictionaryHeader{ .id = id, .batch = batch });
}

// --- Reading ---

/// The enum member with the stored number `value`, or an unsupported type when
/// the number names none.
fn enumOf(comptime E: type, value: anytype) FormatError!E {
    return std.enums.fromInt(E, value) orelse error.UnsupportedType;
}

/// A decoded message: the header table of its kind, and the body length.
pub const Message = struct {
    kind: HeaderKind,
    header: flatbuffer.Table,
    body_length: i64,
};

pub fn readMessage(bytes: []const u8) DecodeError!Message {
    const root = try flatbuffer.Table.root(bytes);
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
pub fn decodeFields(arena: std.mem.Allocator, header: flatbuffer.Table) DecodeError![]Field {
    const vector = (try header.vector(1)) orelse return error.InvalidSchema;
    return decodeFieldVector(arena, vector, 0);
}

fn decodeFieldVector(arena: std.mem.Allocator, vector: flatbuffer.Vector, depth: usize) DecodeError![]Field {
    if (depth > max_depth) return error.UnsupportedType;
    try vector.requireExtent(4);
    const fields = try arena.alloc(Field, vector.count);
    for (fields, 0..) |*field, i| field.* = try decodeField(arena, try vector.table(i), depth);
    return fields;
}

/// The maximum nesting of fields; deeper schemas are refused.
pub const max_depth = 64;

fn decodeField(arena: std.mem.Allocator, table: flatbuffer.Table, depth: usize) DecodeError!Field {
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

fn decodeType(arena: std.mem.Allocator, id: TypeId, table: flatbuffer.Table) DecodeError!Type {
    return switch (id) {
        .bool => .bool,
        .int => blk: {
            const bits = try table.scalar(i32, 0, 0);
            if (bits != 8 and bits != 16 and bits != 32 and bits != 64) return error.UnsupportedType;
            break :blk .{ .int = .{ .bits = @intCast(bits), .signed = (try table.scalar(u8, 1, 0)) != 0 } };
        },
        .floating_point => .{ .float = enumOf(Precision, try table.scalar(u16, 0, 0)) catch return error.UnsupportedType },
        .decimal => blk: {
            const bits = try table.scalar(i32, 2, 128);
            if (bits != 128 and bits != 256) return error.UnsupportedType;
            const precision = try table.scalar(i32, 0, 0);
            const limit: i32 = if (bits == 256) 76 else 38;
            if (precision < 1 or precision > limit) return error.InvalidSchema;
            break :blk .{ .decimal = .{ .precision = precision, .scale = try table.scalar(i32, 1, 0), .bits = bits } };
        },
        .date => .{ .date = enumOf(DateUnit, try table.scalar(u16, 0, 1)) catch return error.UnsupportedType },
        .time => blk: {
            const unit = enumOf(TimeUnit, try table.scalar(u16, 0, 1)) catch return error.UnsupportedType;
            const bits = try table.scalar(i32, 1, 32);
            const valid = switch (unit) {
                .second, .millisecond => bits == 32,
                .microsecond, .nanosecond => bits == 64,
            };
            if (!valid) return error.InvalidSchema;
            break :blk .{ .time = .{ .unit = unit, .bits = bits } };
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
pub const BatchView = struct {
    length: i64,
    nodes: flatbuffer.Vector,
    buffers: flatbuffer.Vector,
    variadic: ?flatbuffer.Vector,
    codec: ?BodyCodec,

    pub fn decode(table: flatbuffer.Table) DecodeError!BatchView {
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

    pub fn node(self: BatchView, index: usize) flatbuffer.ParseError!FieldNode {
        const pos = try self.nodes.at(index, 16);
        const bytes = self.nodes.bytes;
        return .{
            .length = std.mem.readInt(i64, bytes[pos..][0..8], .little),
            .null_count = std.mem.readInt(i64, bytes[pos + 8 ..][0..8], .little),
        };
    }

    pub fn buffer(self: BatchView, index: usize) flatbuffer.ParseError!BufferSpan {
        const pos = try self.buffers.at(index, 16);
        const bytes = self.buffers.bytes;
        return .{
            .offset = std.mem.readInt(i64, bytes[pos..][0..8], .little),
            .length = std.mem.readInt(i64, bytes[pos + 8 ..][0..8], .little),
        };
    }

    /// The variadic buffer count of the view field at `index`, or zero when absent.
    pub fn variadicCount(self: BatchView, index: usize) flatbuffer.ParseError!i64 {
        const vector = self.variadic orelse return 0;
        const pos = try vector.at(index, 8);
        return std.mem.readInt(i64, vector.bytes[pos..][0..8], .little);
    }
};

/// The id, the batch, and whether the entries replace (false) or extend the dictionary.
pub const DictionaryView = struct {
    id: i64,
    batch: BatchView,
    is_delta: bool,

    pub fn decode(table: flatbuffer.Table) DecodeError!DictionaryView {
        const data = (try table.table(1)) orelse return error.InvalidSchema;
        return .{
            .id = try table.scalar(i64, 0, 0),
            .batch = try BatchView.decode(data),
            .is_delta = (try table.scalar(u8, 2, 0)) != 0,
        };
    }
};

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

/// The byte width of one value of a fixed-width type.
pub fn fixedWidth(t: Type) error{UnsupportedType}!usize {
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

test "[failure] - [format]: a schema field with children that its type does not take is refused" {
    const gpa = std.testing.allocator;
    // Type ids of Schema.fbs: Utf8 5, Bool 6, List 12, Struct 13.
    const cases = [_]struct { id: u8, children: usize, valid: bool }{
        .{ .id = 5, .children = 0, .valid = true },   .{ .id = 5, .children = 1, .valid = false },
        .{ .id = 12, .children = 0, .valid = false }, .{ .id = 12, .children = 1, .valid = true },
        .{ .id = 12, .children = 2, .valid = false }, .{ .id = 13, .children = 2, .valid = true },
    };
    for (cases) |case| {
        var builder = flatbuffer.Builder.init(gpa);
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
        var builder = flatbuffer.Builder.init(gpa);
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
