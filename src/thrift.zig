//! Reads and writes Thrift's compact protocol, which Parquet uses for footers, page headers, and
//! page indexes. Internal.
//!
//! The reader borrows its input and does not allocate. Every length and count is checked against
//! the remaining bytes, so callers can use it to size an allocation. Malformed or truncated input
//! fails with `InvalidThrift`, and `short` is set if more bytes could have helped. Nesting is
//! limited to `max_depth`, so that skipping an unknown field cannot overflow the stack.
//!
//! `readStruct` iterates over the fields of a struct, and `saw` tells which ids were present. Each
//! field must be read or skipped before the next one. `value` fails if the field has another type,
//! and `optional` skips such a field and returns null.

const std = @import("std");

const compat = @import("compat.zig");

pub const Error = error{InvalidThrift};

const max_depth = 64;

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

    fn of(header: u8) Type {
        return compat.enumFromInt(Type, @as(u4, @truncate(header)));
    }
};

const Field = struct {
    id: i16,
    type: Type,

    fn holds(field: Field, comptime T: type) bool {
        return switch (T) {
            bool => field.type == .bool_true or field.type == .bool_false,
            []const u8 => field.type == .binary,
            else => field.type == @field(Type, @typeName(T)),
        };
    }
};

const Fields = struct {
    reader: *Reader,
    last: i16 = 0,
    seen: u64 = 0,

    pub fn next(fields: *Fields) Error!?Field {
        const r = fields.reader;
        const header = try r.readByte();
        if (header == 0) {
            r.depth -= 1;
            return null;
        }
        const step = header >> 4;
        const id = if (step == 0) try r.readInt(i16) else std.math.add(i16, fields.last, step) catch return error.InvalidThrift;
        fields.last = id;
        if (id >= 0 and id < 64) fields.seen |= @as(u64, 1) << @intCast(id);
        return .{ .id = id, .type = .of(header) };
    }

    pub fn saw(fields: *const Fields, comptime ids: []const u6) bool {
        comptime var wanted: u64 = 0;
        inline for (ids) |id| wanted |= 1 << id;
        return fields.seen & wanted == wanted;
    }
};

const List = struct {
    elem: Type,
    len: u32,
};

pub const Reader = struct {
    bytes: []const u8,
    pos: usize = 0,
    depth: u8 = 0,
    short: bool = false,

    pub fn remaining(r: *const Reader) usize {
        return r.bytes.len - r.pos;
    }

    fn needsMore(r: *Reader) Error {
        r.short = true;
        return error.InvalidThrift;
    }

    pub fn readStruct(r: *Reader, given: Type) Error!Fields {
        if (given != .@"struct") return error.InvalidThrift;
        try r.enter();
        return .{ .reader = r };
    }

    pub fn readList(r: *Reader, given: Type) Error!List {
        if (given != .list) return error.InvalidThrift;
        const header = try r.readByte();
        const len: u64 = if (header >> 4 == 15) try r.readVarint() else header >> 4;
        if (len > std.math.maxInt(u32)) return error.InvalidThrift;
        if (len > r.remaining()) return r.needsMore();
        return .{ .elem = .of(header), .len = @intCast(len) };
    }

    pub fn value(r: *Reader, comptime T: type, field: Field) Error!T {
        if (@typeInfo(T) == .@"enum") return compat.enumFromInt(T, try r.value(i32, field));
        return try r.optional(T, field) orelse error.InvalidThrift;
    }

    pub fn size(r: *Reader, field: Field) Error!u32 {
        return std.math.cast(u32, try r.value(i32, field)) orelse error.InvalidThrift;
    }

    pub fn optional(r: *Reader, comptime T: type, field: Field) Error!?T {
        if (!field.holds(T)) {
            try r.skipField(field.type);
            return null;
        }
        return switch (T) {
            bool => field.type == .bool_true,
            []const u8 => try r.readBinary(),
            else => try r.readInt(T),
        };
    }

    pub fn readByte(r: *Reader) Error!u8 {
        if (r.pos >= r.bytes.len) return r.needsMore();
        const byte = r.bytes[r.pos];
        r.pos += 1;
        return byte;
    }

    pub fn readVarint(r: *Reader) Error!u64 {
        var result: u64 = 0;
        for (0..10) |i| {
            const byte = try r.readByte();
            if (i == 9 and byte > 1) return error.InvalidThrift;
            const shift: u6 = @intCast(i * 7);
            result |= @as(u64, byte & 0x7f) << shift;
            if (byte & 0x80 == 0) return result;
        }
        return error.InvalidThrift;
    }

    pub fn readInt(r: *Reader, comptime T: type) Error!T {
        if (T == i8) return @bitCast(try r.readByte());
        const Bits = @Int(.unsigned, @bitSizeOf(T));
        const raw = std.math.cast(Bits, try r.readVarint()) orelse return error.InvalidThrift;
        return @bitCast((raw >> 1) ^ (0 -% (raw & 1)));
    }

    pub fn readBinary(r: *Reader) Error![]const u8 {
        const len = try r.readVarint();
        if (len > r.remaining()) return r.needsMore();
        return r.readFixed(@intCast(len));
    }

    fn readFixed(r: *Reader, len: usize) Error![]const u8 {
        if (len > r.remaining()) return r.needsMore();
        const out = r.bytes[r.pos..][0..len];
        r.pos += len;
        return out;
    }

    pub fn skipField(r: *Reader, field_type: Type) Error!void {
        switch (field_type) {
            .bool_true, .bool_false => {},
            else => try r.skipValue(field_type),
        }
    }

    pub fn skipElement(r: *Reader, elem: Type) Error!void {
        switch (elem) {
            .bool_true, .bool_false => _ = try r.readByte(),
            else => try r.skipValue(elem),
        }
    }

    fn skipValue(r: *Reader, value_type: Type) Error!void {
        switch (value_type) {
            .i8 => _ = try r.readByte(),
            .i16, .i32, .i64 => _ = try r.readVarint(),
            .double => _ = try r.readFixed(8),
            .uuid => _ = try r.readFixed(16),
            .binary => _ = try r.readBinary(),
            .list, .set => {
                const list = try r.readList(.list);
                try r.enter();
                defer r.depth -= 1;
                for (0..list.len) |_| try r.skipElement(list.elem);
            },
            .map => {
                const len = try r.readVarint();
                if (len == 0) return;
                if (len > r.remaining() / 2) return r.needsMore();
                const kinds = try r.readByte();
                try r.enter();
                defer r.depth -= 1;
                for (0..@intCast(len)) |_| {
                    try r.skipElement(.of(kinds >> 4));
                    try r.skipElement(.of(kinds));
                }
            },
            .@"struct" => {
                var fields = try r.readStruct(value_type);
                while (try fields.next()) |field| try r.skipField(field.type);
            },
            .stop, .bool_true, .bool_false, _ => return error.InvalidThrift,
        }
    }

    fn enter(r: *Reader) Error!void {
        if (r.depth >= max_depth) return error.InvalidThrift;
        r.depth += 1;
    }
};

pub fn writeUleb(out: *std.Io.Writer, value: u64) std.Io.Writer.Error!void {
    var rest = value;
    while (rest >= 0x80) : (rest >>= 7) try out.writeByte(@as(u8, @truncate(rest)) | 0x80);
    try out.writeByte(@intCast(rest));
}

pub fn writeZigzag(out: *std.Io.Writer, value: i64) std.Io.Writer.Error!void {
    try writeUleb(out, @as(u64, @bitCast(value << 1)) ^ @as(u64, @bitCast(value >> 63)));
}

pub const Writer = struct {
    out: *std.Io.Writer,

    const WriteError = std.Io.Writer.Error;

    pub fn field(c: *Writer, id: i16, kind: Type) WriteError!void {
        try c.out.writeByte(compat.enumToInt(kind));
        try writeZigzag(c.out, id);
    }

    pub fn put(c: *Writer, id: i16, value: anytype) WriteError!void {
        const T = @TypeOf(value);
        switch (@typeInfo(T)) {
            .optional => if (value) |known| try c.put(id, known),
            .@"enum" => try c.put(id, @as(i32, compat.enumToInt(value))),
            .bool => try c.field(id, if (value) .bool_true else .bool_false),
            .int => switch (T) {
                i8 => {
                    try c.field(id, .i8);
                    try c.out.writeByte(@bitCast(value));
                },
                i32 => {
                    try c.field(id, .i32);
                    try writeZigzag(c.out, value);
                },
                else => {
                    try c.field(id, .i64);
                    try writeZigzag(c.out, @intCast(value));
                },
            },
            else => {
                try c.field(id, .binary);
                try c.string(value);
            },
        }
    }

    pub fn list(c: *Writer, id: i16, length: usize, kind: Type) WriteError!void {
        try c.field(id, .list);
        const nibble: u8 = compat.enumToInt(kind);
        if (length < 15) return c.out.writeByte(@as(u8, @intCast(length)) << 4 | nibble);
        try c.out.writeByte(0xf0 | nibble);
        try writeUleb(c.out, length);
    }

    pub fn string(c: *Writer, value: []const u8) WriteError!void {
        try writeUleb(c.out, value.len);
        try c.out.writeAll(value);
    }

    pub fn number(c: *Writer, value: i64) WriteError!void {
        try writeZigzag(c.out, value);
    }

    pub fn stop(c: *Writer) WriteError!void {
        try c.out.writeByte(0);
    }
};

// --- Tests ---

test "[edge] - [thrift]: decodes zigzag varints at the i32 and i64 limits" {
    var r: Reader = .{ .bytes = &.{ 0x00, 0x01, 0x02, 0xfe, 0xff, 0xff, 0xff, 0x0f, 0xff, 0xff, 0xff, 0xff, 0x0f } };
    try std.testing.expectEqual(@as(i32, 0), try r.readInt(i32));
    try std.testing.expectEqual(@as(i32, -1), try r.readInt(i32));
    try std.testing.expectEqual(@as(i32, 1), try r.readInt(i32));
    try std.testing.expectEqual(@as(i32, std.math.maxInt(i32)), try r.readInt(i32));
    try std.testing.expectEqual(@as(i32, std.math.minInt(i32)), try r.readInt(i32));
    try std.testing.expectEqual(@as(usize, 0), r.remaining());

    var wide: Reader = .{ .bytes = &.{ 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01 } };
    try std.testing.expectEqual(@as(i64, std.math.minInt(i64)), try wide.readInt(i64));
}

test "[failure] - [thrift]: rejects overlong, overflowing, and truncated varints" {
    var overlong: Reader = .{ .bytes = &.{ 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00 } };
    try std.testing.expectError(error.InvalidThrift, overlong.readVarint());
    var tenth_byte_too_big: Reader = .{ .bytes = &.{ 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02 } };
    try std.testing.expectError(error.InvalidThrift, tenth_byte_too_big.readVarint());
    var i32_too_big: Reader = .{ .bytes = &.{ 0x80, 0x80, 0x80, 0x80, 0x10 } };
    try std.testing.expectError(error.InvalidThrift, i32_too_big.readInt(i32));
    var truncated: Reader = .{ .bytes = &.{0x80} };
    try std.testing.expectError(error.InvalidThrift, truncated.readVarint());
}

test "[unit] - [thrift]: reads field headers with short deltas and long ids" {
    var r: Reader = .{ .bytes = &.{ 0x15, 0x0a, 0x21, 0x08, 0xd8, 0x04, 0x02, 'a', 'b', 0x00 } };
    var fields = try r.readStruct(.@"struct");
    const first = (try fields.next()).?;
    try std.testing.expectEqual(@as(i16, 1), first.id);
    try std.testing.expectEqual(Type.i32, first.type);
    try std.testing.expectEqual(@as(i32, 5), try r.readInt(i32));
    const flag = (try fields.next()).?;
    try std.testing.expectEqual(@as(i16, 3), flag.id);
    try std.testing.expect(try r.value(bool, flag));
    const long = (try fields.next()).?;
    try std.testing.expectEqual(@as(i16, 300), long.id);
    try std.testing.expectEqualStrings("ab", try r.readBinary());
    try std.testing.expectEqual(@as(?Field, null), try fields.next());
    try std.testing.expect(fields.saw(&.{ 1, 3 }) and !fields.saw(&.{ 1, 2 }));
}

test "[unit] - [thrift]: skips nested structs, lists, maps, and bool list elements" {
    const bytes = [_]u8{
        0x1c, 0x16, 0x02, 0x19, 0x21, 0x01, 0x02, 0x00,
        0x1b, 0x01, 0x85, 0x01, 'k',  0x0e, 0x17, 0,
        0,    0,    0,    0,    0,    0,    0,    0x1d,
    } ++ @as([16]u8, @splat(0xaa)) ++ [_]u8{
        0x13, 0x7f, 0x00, 0xee,
    };
    var r: Reader = .{ .bytes = &bytes };
    try r.skipField(.@"struct");
    try std.testing.expectEqual(@as(usize, 1), r.remaining());
    try std.testing.expectEqual(@as(u8, 0), r.depth);
}

test "[failure] - [thrift]: rejects lengths and counts past the end of input" {
    var binary: Reader = .{ .bytes = &.{ 0x05, 'a', 'b' } };
    try std.testing.expectError(error.InvalidThrift, binary.readBinary());
    var list: Reader = .{ .bytes = &.{ 0xf5, 0x7f, 0x00 } };
    try std.testing.expectError(error.InvalidThrift, list.readList(.list));
    var map: Reader = .{ .bytes = &.{ 0x1b, 0x7f, 0x55, 0x00 } };
    try std.testing.expectError(error.InvalidThrift, map.skipField(.@"struct"));
    var unknown_type: Reader = .{ .bytes = &.{ 0x1e, 0x00 } };
    try std.testing.expectError(error.InvalidThrift, unknown_type.skipField(.@"struct"));
    var missing_stop: Reader = .{ .bytes = &.{ 0x15, 0x02 } };
    try std.testing.expectError(error.InvalidThrift, missing_stop.skipField(.@"struct"));
}

test "[failure] - [thrift]: bounds nesting depth while skipping" {
    const bytes = @as([max_depth + 1]u8, @splat(0x1c)) ++ @as([max_depth + 2]u8, @splat(0x00));
    var r: Reader = .{ .bytes = &bytes };
    try std.testing.expectError(error.InvalidThrift, r.skipField(.@"struct"));
}
