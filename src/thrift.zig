//! Thrift compact protocol reader and writer for Parquet footers and page
//! headers.
//!
//! The reader borrows its input and never allocates. Every varint, length,
//! and element count is checked against the bytes that remain, so malformed
//! or truncated input returns `error.InvalidThrift` in every build mode.
//! Nesting is bounded by `MAX_DEPTH`, so skipping unknown fields cannot
//! exhaust the stack.

const std = @import("std");
const compat = @import("compat.zig");

pub const Error = error{InvalidThrift};

pub const MAX_DEPTH = 64;

/// Compact protocol type ids. A struct field of type bool carries its value
/// in the field header (`bool_true` or `bool_false`); a list element of type
/// bool is one byte.
pub const Type = enum(u4) {
    stop = 0,
    bool_true = 1,
    bool_false = 2,
    i8 = 3,
    i16 = 4,
    i32 = 5,
    i64 = 6,
    double = 7,
    binary = 8,
    list = 9,
    set = 10,
    map = 11,
    @"struct" = 12,
    uuid = 13,
    _,
};

pub const Field = struct {
    id: i16,
    type: Type,

    pub fn isBool(field: Field) bool {
        return field.type == .bool_true or field.type == .bool_false;
    }

    pub fn boolValue(field: Field) bool {
        return field.type == .bool_true;
    }
};

pub const ListHeader = struct {
    elem: Type,
    len: u32,
};

pub const Reader = struct {
    bytes: []const u8,
    pos: usize = 0,
    depth: u8 = 0,

    pub fn init(bytes: []const u8) Reader {
        return .{ .bytes = bytes };
    }

    pub fn remaining(r: *const Reader) usize {
        return r.bytes.len - r.pos;
    }

    pub fn readByte(r: *Reader) Error!u8 {
        if (r.pos >= r.bytes.len) return error.InvalidThrift;
        const byte = r.bytes[r.pos];
        r.pos += 1;
        return byte;
    }

    pub fn readVarint(r: *Reader) Error!u64 {
        var result: u64 = 0;
        for (0..10) |i| {
            const byte = try r.readByte();
            // The tenth byte may only carry bit 63.
            if (i == 9 and byte > 1) return error.InvalidThrift;
            const shift: u6 = @intCast(i * 7);
            result |= @as(u64, byte & 0x7f) << shift;
            if (byte & 0x80 == 0) return result;
        }
        return error.InvalidThrift;
    }

    pub fn readI64(r: *Reader) Error!i64 {
        return unzigzag(i64, try r.readVarint());
    }

    pub fn readI32(r: *Reader) Error!i32 {
        const raw = try r.readVarint();
        if (raw > std.math.maxInt(u32)) return error.InvalidThrift;
        return unzigzag(i32, @intCast(raw));
    }

    pub fn readI16(r: *Reader) Error!i16 {
        const raw = try r.readVarint();
        if (raw > std.math.maxInt(u16)) return error.InvalidThrift;
        return unzigzag(i16, @intCast(raw));
    }

    pub fn readI8(r: *Reader) Error!i8 {
        return @bitCast(try r.readByte());
    }

    pub fn readDouble(r: *Reader) Error!f64 {
        const raw = try r.readFixed(8);
        return @bitCast(std.mem.readInt(u64, raw[0..8], .little));
    }

    /// Returns a slice that borrows from the reader's input.
    pub fn readBinary(r: *Reader) Error![]const u8 {
        const len = try r.readVarint();
        if (len > r.remaining()) return error.InvalidThrift;
        return r.readFixed(@intCast(len));
    }

    pub fn readListBegin(r: *Reader) Error!ListHeader {
        const header = try r.readByte();
        const elem: Type = compat.enumFromInt(Type, @as(u4, @truncate(header)));
        var len: u64 = header >> 4;
        if (len == 15) len = try r.readVarint();
        // Every element takes at least one byte, so a count above the bytes
        // left is malformed. Callers may size allocations from `len`.
        if (len > r.remaining() or len > std.math.maxInt(u32)) return error.InvalidThrift;
        return .{ .elem = elem, .len = @intCast(len) };
    }

    /// Returns the next field header, or null at the struct's stop byte.
    /// `last_id` is the previous field id of the same struct, starting at 0.
    pub fn readFieldBegin(r: *Reader, last_id: *i16) Error!?Field {
        const header = try r.readByte();
        if (header == 0) return null;
        const field_type: Type = compat.enumFromInt(Type, @as(u4, @truncate(header)));
        const delta: u4 = @intCast(header >> 4);
        const id: i16 = if (delta != 0)
            std.math.add(i16, last_id.*, delta) catch return error.InvalidThrift
        else
            try r.readI16();
        last_id.* = id;
        return .{ .id = id, .type = field_type };
    }

    /// Skips the value of a struct field whose header was just read. Use it for
    /// unknown field ids and for known ids whose value the caller does not use.
    /// A field the caller uses with an unexpected wire type is malformed, so
    /// the caller returns `InvalidThrift`.
    pub fn skipField(r: *Reader, field_type: Type) Error!void {
        switch (field_type) {
            .bool_true, .bool_false => {},
            else => try r.skipValue(field_type),
        }
    }

    /// Skips one list, set, or map element of the given type.
    pub fn skipElement(r: *Reader, elem: Type) Error!void {
        switch (elem) {
            .bool_true, .bool_false => _ = try r.readByte(),
            else => try r.skipValue(elem),
        }
    }

    /// Skips a struct body up to and including its stop byte.
    pub fn skipStruct(r: *Reader) Error!void {
        try r.enter();
        defer r.depth -= 1;
        var last: i16 = 0;
        while (try r.readFieldBegin(&last)) |field| try r.skipField(field.type);
    }

    /// Increments the nesting depth. The caller decrements `depth` when the
    /// nested struct or collection ends.
    pub fn enter(r: *Reader) Error!void {
        if (r.depth >= MAX_DEPTH) return error.InvalidThrift;
        r.depth += 1;
    }

    fn skipValue(r: *Reader, value_type: Type) Error!void {
        switch (value_type) {
            .i8 => _ = try r.readByte(),
            .i16, .i32, .i64 => _ = try r.readVarint(),
            .double => _ = try r.readFixed(8),
            .uuid => _ = try r.readFixed(16),
            .binary => _ = try r.readBinary(),
            .list, .set => {
                const list = try r.readListBegin();
                try r.enter();
                defer r.depth -= 1;
                for (0..list.len) |_| try r.skipElement(list.elem);
            },
            .map => {
                const len = try r.readVarint();
                if (len == 0) return;
                // Each entry holds a key and a value of at least one byte each.
                if (len > r.remaining() / 2) return error.InvalidThrift;
                const kinds = try r.readByte();
                const key: Type = compat.enumFromInt(Type, @as(u4, @truncate(kinds >> 4)));
                const value: Type = compat.enumFromInt(Type, @as(u4, @truncate(kinds)));
                try r.enter();
                defer r.depth -= 1;
                for (0..@intCast(len)) |_| {
                    try r.skipElement(key);
                    try r.skipElement(value);
                }
            },
            .@"struct" => try r.skipStruct(),
            .stop, .bool_true, .bool_false, _ => return error.InvalidThrift,
        }
    }

    fn readFixed(r: *Reader, len: usize) Error![]const u8 {
        if (len > r.remaining()) return error.InvalidThrift;
        const out = r.bytes[r.pos..][0..len];
        r.pos += len;
        return out;
    }
};

fn unzigzag(comptime T: type, raw: @Int(.unsigned, @bitSizeOf(T))) T {
    const U = @TypeOf(raw);
    return @bitCast((raw >> 1) ^ (@as(U, 0) -% (raw & 1)));
}

/// Writes an unsigned LEB128 varint, as the compact protocol and the Parquet
/// RLE and delta encodings store lengths and counts.
pub fn writeUleb(out: *std.Io.Writer, value: u64) std.Io.Writer.Error!void {
    var rest = value;
    while (rest >= 0x80) : (rest >>= 7) try out.writeByte(@as(u8, @truncate(rest)) | 0x80);
    try out.writeByte(@intCast(rest));
}

/// Writes a signed value as a zigzag varint.
pub fn writeZigzag(out: *std.Io.Writer, value: i64) std.Io.Writer.Error!void {
    try writeUleb(out, @as(u64, @bitCast(value << 1)) ^ @as(u64, @bitCast(value >> 63)));
}

/// Thrift compact protocol writer for footers and page headers. It writes
/// field headers in long form (type byte, then the zigzag field id).
pub const Writer = struct {
    out: *std.Io.Writer,

    pub fn unsigned(c: *Writer, value: u64) std.Io.Writer.Error!void {
        try writeUleb(c.out, value);
    }
    pub fn signed(c: *Writer, value: i64) std.Io.Writer.Error!void {
        try writeZigzag(c.out, value);
    }
    pub fn field(c: *Writer, id: i16, kind: u8) std.Io.Writer.Error!void {
        try c.out.writeByte(kind);
        try c.signed(id);
    }
    pub fn integer(c: *Writer, id: i16, value: i32) std.Io.Writer.Error!void {
        try c.field(id, 5);
        try c.signed(value);
    }
    pub fn long(c: *Writer, id: i16, value: i64) std.Io.Writer.Error!void {
        try c.field(id, 6);
        try c.signed(value);
    }
    pub fn string(c: *Writer, value: []const u8) std.Io.Writer.Error!void {
        try c.unsigned(value.len);
        try c.out.writeAll(value);
    }
    pub fn binary(c: *Writer, id: i16, value: []const u8) std.Io.Writer.Error!void {
        try c.field(id, 8);
        try c.string(value);
    }
    pub fn list(c: *Writer, length: usize, kind: u8) std.Io.Writer.Error!void {
        if (length < 15) try c.out.writeByte((@as(u8, @intCast(length)) << 4) | kind) else {
            try c.out.writeByte(0xf0 | kind);
            try c.unsigned(length);
        }
    }
    pub fn stop(c: *Writer) std.Io.Writer.Error!void {
        try c.out.writeByte(0);
    }
};

test "[edge] - [thrift]: decodes zigzag varints at the i32 and i64 limits" {
    // Compact protocol zigzag: 0 -> 0, -1 -> 1, 1 -> 2, maxInt(i32) -> 0xfffffffe.
    var r = Reader.init(&.{ 0x00, 0x01, 0x02, 0xfe, 0xff, 0xff, 0xff, 0x0f, 0xff, 0xff, 0xff, 0xff, 0x0f });
    try std.testing.expectEqual(@as(i32, 0), try r.readI32());
    try std.testing.expectEqual(@as(i32, -1), try r.readI32());
    try std.testing.expectEqual(@as(i32, 1), try r.readI32());
    try std.testing.expectEqual(@as(i32, std.math.maxInt(i32)), try r.readI32());
    try std.testing.expectEqual(@as(i32, std.math.minInt(i32)), try r.readI32());
    try std.testing.expectEqual(@as(usize, 0), r.remaining());

    var wide = Reader.init(&.{ 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01 });
    try std.testing.expectEqual(@as(i64, std.math.minInt(i64)), try wide.readI64());
}

test "[failure] - [thrift]: rejects overlong, overflowing, and truncated varints" {
    var overlong = Reader.init(&.{ 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00 });
    try std.testing.expectError(error.InvalidThrift, overlong.readVarint());
    var tenth_byte_too_big = Reader.init(&.{ 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02 });
    try std.testing.expectError(error.InvalidThrift, tenth_byte_too_big.readVarint());
    var i32_too_big = Reader.init(&.{ 0x80, 0x80, 0x80, 0x80, 0x10 });
    try std.testing.expectError(error.InvalidThrift, i32_too_big.readI32());
    var truncated = Reader.init(&.{0x80});
    try std.testing.expectError(error.InvalidThrift, truncated.readVarint());
}

test "[unit] - [thrift]: reads field headers with short deltas and long ids" {
    // Field 1 i32 = 5, field 3 bool true, field 300 (long form) binary "ab", stop.
    var r = Reader.init(&.{ 0x15, 0x0a, 0x21, 0x08, 0xd8, 0x04, 0x02, 'a', 'b', 0x00 });
    var last: i16 = 0;
    const first = (try r.readFieldBegin(&last)).?;
    try std.testing.expectEqual(@as(i16, 1), first.id);
    try std.testing.expectEqual(Type.i32, first.type);
    try std.testing.expectEqual(@as(i32, 5), try r.readI32());
    const flag = (try r.readFieldBegin(&last)).?;
    try std.testing.expectEqual(@as(i16, 3), flag.id);
    try std.testing.expect(flag.isBool() and flag.boolValue());
    const long = (try r.readFieldBegin(&last)).?;
    try std.testing.expectEqual(@as(i16, 300), long.id);
    try std.testing.expectEqualStrings("ab", try r.readBinary());
    try std.testing.expectEqual(@as(?Field, null), try r.readFieldBegin(&last));
}

test "[unit] - [thrift]: skips nested structs, lists, maps, and bool list elements" {
    const bytes = [_]u8{
        // field 1: struct { field 1: i64 = 1, field 2: list<bool>[2] }
        0x1c, 0x16, 0x02, 0x19, 0x21, 0x01, 0x02, 0x00,
        // field 2: map<binary, i32> { "k": 7 }
        0x1b, 0x01, 0x85, 0x01, 'k',  0x0e,
        // field 3: double, field 4: uuid
        0x17, 0,
        0,    0,    0,    0,    0,    0,    0,    0x1d,
    } ++ @as([16]u8, @splat(0xaa)) ++ [_]u8{
        // field 5: i8, stop, then one trailing byte the skip must not consume.
        0x13, 0x7f, 0x00, 0xee,
    };
    var r = Reader.init(&bytes);
    try r.skipStruct();
    try std.testing.expectEqual(@as(usize, 1), r.remaining());
    try std.testing.expectEqual(@as(u8, 0), r.depth);
}

test "[failure] - [thrift]: rejects lengths and counts past the end of input" {
    var binary = Reader.init(&.{ 0x05, 'a', 'b' });
    try std.testing.expectError(error.InvalidThrift, binary.readBinary());
    // A list header claiming 15+ elements with one byte left.
    var list = Reader.init(&.{ 0xf5, 0x7f, 0x00 });
    try std.testing.expectError(error.InvalidThrift, list.readListBegin());
    var map = Reader.init(&.{ 0x1b, 0x7f, 0x55, 0x00 });
    try std.testing.expectError(error.InvalidThrift, map.skipStruct());
    var unknown_type = Reader.init(&.{ 0x1e, 0x00 });
    try std.testing.expectError(error.InvalidThrift, unknown_type.skipStruct());
    var missing_stop = Reader.init(&.{ 0x15, 0x02 });
    try std.testing.expectError(error.InvalidThrift, missing_stop.skipStruct());
}

test "[failure] - [thrift]: bounds nesting depth while skipping" {
    // MAX_DEPTH + 1 nested structs, each opened by field 1 of type struct.
    const bytes = @as([MAX_DEPTH + 1]u8, @splat(0x1c)) ++ @as([MAX_DEPTH + 2]u8, @splat(0x00));
    var r = Reader.init(&bytes);
    try std.testing.expectError(error.InvalidThrift, r.skipStruct());
}
