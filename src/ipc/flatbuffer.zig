//! Flatbuffers as the Arrow IPC metadata uses them, without generated code.
//!
//! The builder writes from the end of the result toward its start, so an object
//! is written after the objects it refers to, and every reference is a positive
//! distance. An object is named by its mark: the count of bytes written when its
//! first (lowest-address) byte was written. The reader checks every offset,
//! length, and vtable entry against the buffer before it follows it.

const std = @import("std");

pub const BuildError = error{ OutOfMemory, Overflow };
pub const ParseError = error{InvalidFlatbuffer};

/// The most fields one table may declare.
pub const max_fields = 8;

/// One field of a table, in declaration order. `none` leaves the field absent,
/// which a reader sees as the field's default.
pub const Value = union(enum) {
    none,
    u8: u8,
    i16: i16,
    i32: i32,
    i64: i64,
    /// A table, string, or vector written earlier, named by its mark.
    ref: usize,
};

pub const Builder = struct {
    allocator: std.mem.Allocator,
    /// The result in reverse: the last byte of the result is first.
    reversed: std.ArrayList(u8) = .empty,

    pub fn init(allocator: std.mem.Allocator) Builder {
        return .{ .allocator = allocator };
    }

    pub fn deinit(self: *Builder) void {
        self.reversed.deinit(self.allocator);
        self.* = undefined;
    }

    /// The number of bytes written so far: the distance of the last byte from the
    /// end of the result.
    pub fn mark(self: *const Builder) usize {
        return self.reversed.items.len;
    }

    /// Writes zeros so that an object of `size` bytes written next ends on a
    /// multiple of `alignment`.
    fn pad(self: *Builder, alignment: usize, size: usize) BuildError!void {
        const zeros = (alignment - (self.mark() + size) % alignment) % alignment;
        for (0..zeros) |_| try self.reversed.append(self.allocator, 0);
    }

    fn appendLe(self: *Builder, comptime T: type, value: T) BuildError!usize {
        var bytes: [@sizeOf(T)]u8 = undefined;
        std.mem.writeInt(T, &bytes, value, .little);
        var i = bytes.len;
        while (i > 0) {
            i -= 1;
            try self.reversed.append(self.allocator, bytes[i]);
        }
        return self.mark();
    }

    /// Writes a scalar aligned to its own size and returns its mark.
    pub fn scalar(self: *Builder, comptime T: type, value: T) BuildError!usize {
        try self.pad(@sizeOf(T), @sizeOf(T));
        return self.appendLe(T, value);
    }

    /// Writes a 32-bit reference to the object named by `target`, which is written.
    fn reference(self: *Builder, target: usize) BuildError!usize {
        try self.pad(4, 4);
        const distance = std.math.cast(u32, self.mark() + 4 - target) orelse return error.Overflow;
        return self.appendLe(u32, distance);
    }

    /// Writes a string as a length, its bytes, and a terminating zero.
    pub fn string(self: *Builder, text: []const u8) BuildError!usize {
        const length = std.math.cast(u32, text.len) orelse return error.Overflow;
        try self.pad(4, text.len + 1 + 4);
        try self.reversed.append(self.allocator, 0);
        var i = text.len;
        while (i > 0) {
            i -= 1;
            try self.reversed.append(self.allocator, text[i]);
        }
        return self.appendLe(u32, length);
    }

    /// Writes a table whose fields are `values` in declaration order, and returns
    /// its mark. Its vtable is written after it, at lower addresses.
    pub fn table(self: *Builder, values: []const Value) BuildError!usize {
        std.debug.assert(values.len <= max_fields);
        var slots: [max_fields]usize = @splat(0);
        var sizes: [max_fields]usize = @splat(0);
        var i = values.len;
        while (i > 0) {
            i -= 1;
            switch (values[i]) {
                .none => {},
                .u8 => |v| {
                    slots[i] = try self.scalar(u8, v);
                    sizes[i] = 1;
                },
                .i16 => |v| {
                    slots[i] = try self.scalar(i16, v);
                    sizes[i] = 2;
                },
                .i32 => |v| {
                    slots[i] = try self.scalar(i32, v);
                    sizes[i] = 4;
                },
                .i64 => |v| {
                    slots[i] = try self.scalar(i64, v);
                    sizes[i] = 8;
                },
                .ref => |target| {
                    slots[i] = try self.reference(target);
                    sizes[i] = 4;
                },
            }
        }
        // The soffset is a placeholder until the vtable's position is known.
        try self.pad(4, 4);
        const table_mark = try self.appendLe(i32, 0);
        var table_size: usize = 4;
        for (values, 0..) |value, field| {
            if (value == .none) continue;
            table_size = @max(table_size, table_mark - slots[field] + sizes[field]);
        }
        const count = values.len;
        try self.pad(2, 2 * (count + 2));
        var field = count;
        while (field > 0) {
            field -= 1;
            const offset: u16 = if (values[field] == .none) 0 else std.math.cast(u16, table_mark - slots[field]) orelse return error.Overflow;
            _ = try self.appendLe(u16, offset);
        }
        _ = try self.appendLe(u16, std.math.cast(u16, table_size) orelse return error.Overflow);
        const vtable_mark = try self.appendLe(u16, @intCast(2 * (count + 2)));
        const soffset = std.math.cast(i32, @as(isize, @intCast(vtable_mark)) - @as(isize, @intCast(table_mark))) orelse return error.Overflow;
        self.patch(table_mark, @bitCast(soffset));
        return table_mark;
    }

    /// Starts a vector of `count` elements of `size` bytes, aligned to
    /// `alignment` (4 or 8). The elements are then written last to first, and
    /// `endVector` writes the count.
    pub fn startVector(self: *Builder, count: usize, size: usize, alignment: usize) BuildError!void {
        std.debug.assert(alignment == 4 or alignment == 8);
        const bytes = std.math.mul(usize, count, size) catch return error.Overflow;
        try self.pad(alignment, bytes);
    }

    pub fn endVector(self: *Builder, count: usize) BuildError!usize {
        return self.appendLe(u32, std.math.cast(u32, count) orelse return error.Overflow);
    }

    /// Writes a vector of references, which are written already, and returns its mark.
    pub fn referenceVector(self: *Builder, targets: []const usize) BuildError!usize {
        try self.startVector(targets.len, 4, 4);
        var i = targets.len;
        while (i > 0) {
            i -= 1;
            _ = try self.reference(targets[i]);
        }
        return self.endVector(targets.len);
    }

    /// Writes the root reference and returns the finished bytes, owned by the
    /// caller. The result is a multiple of eight bytes long.
    pub fn finish(self: *Builder, root: usize) BuildError![]u8 {
        try self.pad(8, 4);
        _ = try self.reference(root);
        const size = self.mark();
        const out = try self.allocator.alloc(u8, size);
        for (out, 0..) |*byte, i| byte.* = self.reversed.items[size - 1 - i];
        return out;
    }

    /// Overwrites the four bytes of the scalar whose mark is `mark`.
    fn patch(self: *Builder, mark_value: usize, value: u32) void {
        var bytes: [4]u8 = undefined;
        std.mem.writeInt(u32, &bytes, value, .little);
        for (bytes, 0..) |byte, k| self.reversed.items[mark_value - 1 - k] = byte;
    }
};

/// A table read from a finished buffer. Every access is checked against the
/// buffer, and an absent field is `null`.
pub const Table = struct {
    bytes: []const u8,
    /// The position of the table's first byte, its soffset.
    pos: usize,
    /// The position of its vtable.
    vtable: usize,
    vtable_size: usize,
    table_size: usize,

    /// The table at the root of a finished buffer.
    pub fn root(bytes: []const u8) ParseError!Table {
        const pos = try readAt(u32, bytes, 0);
        return tableAt(bytes, pos);
    }

    fn tableAt(bytes: []const u8, pos: usize) ParseError!Table {
        const soffset = try readAt(i32, bytes, pos);
        const vtable = std.math.cast(usize, @as(isize, @intCast(pos)) - soffset) orelse return error.InvalidFlatbuffer;
        const vtable_size = try readAt(u16, bytes, vtable);
        const table_size = try readAt(u16, bytes, vtable + 2);
        if (vtable_size < 4 or vtable_size % 2 != 0 or table_size < 4) return error.InvalidFlatbuffer;
        if (vtable_size > bytes.len - vtable) return error.InvalidFlatbuffer;
        if (table_size > bytes.len - pos) return error.InvalidFlatbuffer;
        return .{ .bytes = bytes, .pos = pos, .vtable = vtable, .vtable_size = vtable_size, .table_size = table_size };
    }

    /// The position of field `id` when it is present, after checking that its
    /// `size` bytes lie inside the table.
    fn fieldPos(self: Table, id: usize, size: usize) ParseError!?usize {
        const entry = 4 + 2 * id;
        if (entry + 2 > self.vtable_size) return null;
        const offset = try readAt(u16, self.bytes, self.vtable + entry);
        if (offset == 0) return null;
        if (@as(usize, offset) + size > self.table_size) return error.InvalidFlatbuffer;
        return self.pos + offset;
    }

    /// A scalar field, or `default` when it is absent.
    pub fn scalar(self: Table, comptime T: type, id: usize, default: T) ParseError!T {
        const pos = (try self.fieldPos(id, @sizeOf(T))) orelse return default;
        return readAt(T, self.bytes, pos);
    }

    /// A table field, or `null` when it is absent.
    pub fn table(self: Table, id: usize) ParseError!?Table {
        const pos = (try self.fieldPos(id, 4)) orelse return null;
        return try tableAt(self.bytes, try followReference(self.bytes, pos));
    }

    /// A string field, or `null` when it is absent.
    pub fn string(self: Table, id: usize) ParseError!?[]const u8 {
        const pos = (try self.fieldPos(id, 4)) orelse return null;
        const at = try followReference(self.bytes, pos);
        const length = try readAt(u32, self.bytes, at);
        return try sliceAt(self.bytes, at + 4, length);
    }

    /// A vector field, or `null` when it is absent.
    pub fn vector(self: Table, id: usize) ParseError!?Vector {
        const pos = (try self.fieldPos(id, 4)) orelse return null;
        const at = try followReference(self.bytes, pos);
        const count = try readAt(u32, self.bytes, at);
        return .{ .bytes = self.bytes, .start = at + 4, .count = count };
    }
};

/// A vector read from a finished buffer: `count` elements from `start`.
pub const Vector = struct {
    bytes: []const u8,
    start: usize,
    count: usize,

    /// The position of element `index` of `size` bytes, after checking that the
    /// element lies inside the buffer.
    pub fn at(self: Vector, index: usize, size: usize) ParseError!usize {
        if (index >= self.count) return error.InvalidFlatbuffer;
        const pos = std.math.add(usize, self.start, std.math.mul(usize, index, size) catch return error.InvalidFlatbuffer) catch return error.InvalidFlatbuffer;
        _ = try sliceAt(self.bytes, pos, size);
        return pos;
    }

    /// Checks that all `count` elements of `size` bytes lie inside the buffer. A
    /// caller that allocates one slot per element checks this first, so a damaged
    /// count cannot reserve more memory than the buffer holds.
    pub fn requireExtent(self: Vector, size: usize) ParseError!void {
        const total = std.math.mul(usize, self.count, size) catch return error.InvalidFlatbuffer;
        _ = try sliceAt(self.bytes, self.start, total);
    }

    /// The table element `index`.
    pub fn table(self: Vector, index: usize) ParseError!Table {
        const pos = try self.at(index, 4);
        return Table.tableAt(self.bytes, try followReference(self.bytes, pos));
    }

    /// The string element `index`.
    pub fn string(self: Vector, index: usize) ParseError![]const u8 {
        const pos = try self.at(index, 4);
        const at_pos = try followReference(self.bytes, pos);
        const length = try readAt(u32, self.bytes, at_pos);
        return sliceAt(self.bytes, at_pos + 4, length);
    }
};

/// The position a 32-bit reference at `pos` points to. A reference moves forward
/// and stays in the buffer, so following references always ends.
fn followReference(bytes: []const u8, pos: usize) ParseError!usize {
    const distance = try readAt(u32, bytes, pos);
    if (distance == 0) return error.InvalidFlatbuffer;
    const target = std.math.add(usize, pos, distance) catch return error.InvalidFlatbuffer;
    if (target >= bytes.len) return error.InvalidFlatbuffer;
    return target;
}

fn readAt(comptime T: type, bytes: []const u8, pos: usize) ParseError!T {
    const slice = try sliceAt(bytes, pos, @sizeOf(T));
    return std.mem.readInt(T, slice[0..@sizeOf(T)], .little);
}

fn sliceAt(bytes: []const u8, pos: usize, length: usize) ParseError![]const u8 {
    const end = std.math.add(usize, pos, length) catch return error.InvalidFlatbuffer;
    if (end > bytes.len) return error.InvalidFlatbuffer;
    return bytes[pos..end];
}

test "[unit] - [flatbuffer]: a table with scalars, a string, and a vector reads back" {
    const gpa = std.testing.allocator;
    var builder = Builder.init(gpa);
    defer builder.deinit();
    const name = try builder.string("col");
    const first = try builder.table(&.{ .{ .i64 = 7 }, .{ .u8 = 3 } });
    const items = try builder.referenceVector(&.{first});
    const root = try builder.table(&.{ .{ .ref = name }, .none, .{ .i16 = -2 }, .{ .ref = items } });
    const bytes = try builder.finish(root);
    defer gpa.free(bytes);
    const table = try Table.root(bytes);
    try std.testing.expectEqualStrings("col", (try table.string(0)).?);
    try std.testing.expectEqual(@as(u8, 9), try table.scalar(u8, 1, 9));
    try std.testing.expectEqual(@as(i16, -2), try table.scalar(i16, 2, 0));
    const list = (try table.vector(3)).?;
    try std.testing.expectEqual(@as(usize, 1), list.count);
    const child = try list.table(0);
    try std.testing.expectEqual(@as(i64, 7), try child.scalar(i64, 0, 0));
    try std.testing.expectEqual(@as(u8, 3), try child.scalar(u8, 1, 0));
    try std.testing.expect((try child.vector(5)) == null);
}

test "[failure] - [flatbuffer]: a reference past the buffer is refused" {
    const gpa = std.testing.allocator;
    var builder = Builder.init(gpa);
    defer builder.deinit();
    const name = try builder.string("x");
    const root = try builder.table(&.{.{ .ref = name }});
    const bytes = try builder.finish(root);
    defer gpa.free(bytes);
    var damaged = try gpa.dupe(u8, bytes);
    defer gpa.free(damaged);
    std.mem.writeInt(u32, damaged[0..4], @intCast(damaged.len), .little);
    try std.testing.expectError(error.InvalidFlatbuffer, Table.root(damaged));
}
