//! The values of Arrow arrays, read from their buffers without the library, so that a check
//! compares what was written with what was read, and not two results of the same code.

const std = @import("std");
const zparq = @import("zparq");

const arrow = zparq.arrow;
const Literal = zparq.predicate.Literal;

/// One value of an array. `index` counts from the start of the array's buffers.
pub const Cell = struct {
    schema: *const arrow.Schema,
    array: *const arrow.Array,
    index: usize,

    pub fn format(cell: Cell) []const u8 {
        return std.mem.span(cell.schema.format.?);
    }

    fn buffer(cell: Cell, number: usize) [*]const u8 {
        return @ptrCast(cell.array.buffers.?[number].?);
    }

    pub fn isNull(cell: Cell) bool {
        const validity: [*]const u8 = @ptrCast(cell.array.buffers.?[0] orelse return false);
        return !bitAt(validity, cell.index);
    }

    /// The value of child `k` of a struct's value.
    pub fn child(cell: Cell, k: usize) Cell {
        const array = cell.array.children.?[k];
        return .{ .schema = cell.schema.children.?[k], .array = array, .index = @as(usize, @intCast(array.offset)) + cell.index };
    }

    /// Element `j` of the child of a list array.
    fn element(cell: Cell, j: usize) Cell {
        const array = cell.array.children.?[0];
        return .{ .schema = cell.schema.children.?[0], .array = array, .index = @as(usize, @intCast(array.offset)) + j };
    }

    /// Where the elements of a list or the bytes of a byte array begin and end.
    fn range(cell: Cell) [2]usize {
        const offsets = cell.buffer(1);
        const name = cell.format();
        const wide = if (name[0] == '+') name[1] == 'L' else name[0] == 'U' or name[0] == 'Z';
        var ends: [2]usize = undefined;
        for (&ends, cell.index..) |*end, i| end.* = if (wide) @intCast(std.mem.readInt(i64, offsets[i * 8 ..][0..8], .little)) else @intCast(std.mem.readInt(i32, offsets[i * 4 ..][0..4], .little));
        return ends;
    }

    pub fn boolean(cell: Cell) bool {
        return bitAt(cell.buffer(1), cell.index);
    }

    /// The bytes of a value whose type is `Kind.bytes`.
    pub fn bytes(cell: Cell) []const u8 {
        if (cell.array.dictionary) |dictionary| {
            const entry: Cell = .{ .schema = cell.schema.dictionary.?, .array = dictionary, .index = @intCast(std.mem.readInt(i32, cell.buffer(1)[cell.index * 4 ..][0..4], .little)) };
            return entry.bytes();
        }
        if (cell.format()[0] == 'v') {
            const view = cell.buffer(1)[cell.index * 16 ..][0..16];
            const size: usize = @intCast(std.mem.readInt(i32, view[0..4], .little));
            if (size <= 12) return view[4..][0..size];
            const from: usize = @intCast(std.mem.readInt(i32, view[12..16], .little));
            return cell.buffer(2 + @as(usize, @intCast(std.mem.readInt(i32, view[8..12], .little))))[from..][0..size];
        }
        const ends = cell.range();
        return cell.buffer(2)[ends[0]..ends[1]];
    }

    /// The bytes of a value whose type is `Kind.fixed`.
    fn fixed(cell: Cell) []const u8 {
        const name = cell.format();
        const width: usize = if (std.mem.startsWith(u8, name, "w:"))
            std.fmt.parseInt(usize, name[2..], 10) catch unreachable
        else if (std.mem.startsWith(u8, name, "d:"))
            16
        else if (std.mem.eql(u8, name, "tdD") or std.mem.eql(u8, name, "ttm"))
            4
        else if (name.len > 1) 8 else switch (name[0]) {
            'c', 'C' => 1,
            's', 'S', 'e' => 2,
            'i', 'I', 'f' => 4,
            else => 8,
        };
        return cell.buffer(1)[cell.index * width ..][0..width];
    }

    /// The value of an integer, a date, a time, or a decimal without its scale; null for a
    /// value of another type.
    pub fn integer(cell: Cell) ?i128 {
        if (kindOf(cell.schema) != .fixed) return null;
        const name = cell.format();
        if (name[0] == 'w' or name[0] == 'e' or name[0] == 'f' or name[0] == 'g') return null;
        const value = cell.fixed();
        return switch (value.len) {
            1 => whole(u8, i8, cell),
            2 => whole(u16, i16, cell),
            4 => whole(u32, i32, cell),
            8 => whole(u64, i64, cell),
            else => std.mem.readInt(i128, value[0..16], .little),
        };
    }

    fn whole(comptime Unsigned: type, comptime Signed: type, cell: Cell) i128 {
        const bytes_of = cell.fixed()[0..@sizeOf(Signed)];
        return if (isUnsigned(cell.schema)) std.mem.readInt(Unsigned, bytes_of, .little) else std.mem.readInt(Signed, bytes_of, .little);
    }

    /// The place of a FLOAT16, FLOAT, or DOUBLE in the IEEE 754 total order; null for a value
    /// of another type.
    fn floatKey(cell: Cell) ?u64 {
        const name = cell.format();
        if (name.len != 1 or std.mem.indexOfScalar(u8, "efg", name[0]) == null) return null;
        return switch (cell.fixed().len) {
            2 => total(u16, cell),
            4 => total(u32, cell),
            else => total(u64, cell),
        };
    }

    fn total(comptime Bits: type, cell: Cell) u64 {
        const bits = std.mem.readInt(Bits, cell.fixed()[0..@sizeOf(Bits)], .little);
        const sign: Bits = 1 << (@bitSizeOf(Bits) - 1);
        return if (bits & sign != 0) ~bits else bits | sign;
    }

    pub fn isNan(cell: Cell) bool {
        const name = cell.format();
        if (!std.mem.eql(u8, name, "e")) return std.math.isNan(cell.float() orelse return false);
        return std.mem.readInt(u16, cell.fixed()[0..2], .little) & 0x7fff > 0x7c00;
    }

    /// Whether a value comes before another of its type in the order of the type's statistics.
    pub fn precedes(cell: Cell, other: Cell) bool {
        if (cell.floatKey()) |key| return key < other.floatKey().?;
        if (cell.integer()) |value| return value < other.integer().?;
        return switch (kindOf(cell.schema)) {
            .boolean => !cell.boolean() and other.boolean(),
            .bytes => std.mem.order(u8, cell.bytes(), other.bytes()) == .lt,
            else => std.mem.order(u8, cell.fixed(), other.fixed()) == .lt,
        };
    }

    /// The bytes of a value as a Parquet bound has them, for a column of this type and length.
    pub fn plain(cell: Cell, physical: zparq.PhysicalType, length: usize, out: *[16]u8) []const u8 {
        switch (physical) {
            .boolean => out[0] = @intFromBool(cell.boolean()),
            .int32 => std.mem.writeInt(u32, out[0..4], @truncate(@as(u128, @bitCast(cell.integer().?))), .little),
            .int64 => std.mem.writeInt(u64, out[0..8], @truncate(@as(u128, @bitCast(cell.integer().?))), .little),
            .byte_array => return cell.bytes(),
            else => {
                // Only a decimal is not stored as Arrow has it.
                const value = cell.integer() orelse return cell.fixed();
                std.mem.writeInt(i128, out, value, .big);
                return out[16 - length ..];
            },
        }
        return out[0 .. physical.fixedWidth(0) orelse 1];
    }

    /// Hands `each.add` the values of the leaf that `path` leads to, in their order, and null
    /// for every entry that has none: a null at any depth, or an empty list.
    pub fn visit(cell: Cell, path: []const usize, each: anytype) void {
        if (cell.isNull()) return each.add(null);
        switch (kindOf(cell.schema)) {
            .structure => cell.child(path[0]).visit(path[1..], each),
            .list => {
                const ends = cell.range();
                if (ends[0] == ends[1]) each.add(null);
                for (ends[0]..ends[1]) |j| cell.element(j).visit(path[1..], each);
            },
            else => each.add(cell),
        }
    }

    /// The value of a FLOAT or a DOUBLE; null for a value of another type.
    pub fn float(cell: Cell) ?f64 {
        const name = cell.format();
        if (std.mem.eql(u8, name, "f")) return @as(f32, @bitCast(std.mem.readInt(u32, cell.fixed()[0..4], .little)));
        if (std.mem.eql(u8, name, "g")) return @bitCast(std.mem.readInt(u64, cell.fixed()[0..8], .little));
        return null;
    }

    /// The order of a value and a literal, or null when one of them is NaN. A literal is
    /// compared with a FLOAT as it is, or `rounded` to one.
    fn order(cell: Cell, literal: Literal, rounded: bool) ?std.math.Order {
        switch (literal) {
            .signed => |value| return std.math.order(cell.integer().?, value),
            .unsigned => |value| return std.math.order(cell.integer().?, value),
            .bytes => |value| return std.mem.order(u8, cell.bytes(), value),
            .float => |given| {
                const value = cell.float().?;
                if (std.math.isNan(value)) return null;
                return std.math.order(value, if (rounded and cell.format()[0] == 'f') @as(f32, @floatCast(given)) else given);
            },
        }
    }

    /// Whether a value that is not null matches a comparison of a filter.
    pub fn matches(cell: Cell, op: zparq.predicate.Op) bool {
        return cell.compares(op, false) or cell.compares(op, true);
    }

    fn compares(cell: Cell, op: zparq.predicate.Op, rounded: bool) bool {
        return switch (op) {
            .is_null => false,
            .is_not_null => true,
            .eq => |value| cell.order(value, rounded) == .eq,
            .lt => |value| cell.order(value, rounded) == .lt,
            .le => |value| (cell.order(value, rounded) orelse return false) != .gt,
            .gt => |value| cell.order(value, rounded) == .gt,
            .ge => |value| (cell.order(value, rounded) orelse return false) != .lt,
            .between => |ends| (cell.order(ends.lo, rounded) orelse return false) != .lt and (cell.order(ends.hi, rounded) orelse return false) != .gt,
        };
    }
};

/// How the values of a type are stored.
pub const Kind = enum { structure, list, bytes, boolean, fixed };

pub fn kindOf(schema: *const arrow.Schema) Kind {
    if (schema.dictionary != null) return .bytes;
    const name = std.mem.span(schema.format.?);
    if (name[0] == '+') return if (name[1] == 's') .structure else .list;
    if (name[0] == 'v') return .bytes;
    if (name.len > 1) return .fixed;
    return switch (name[0]) {
        'b' => .boolean,
        'u', 'U', 'z', 'Z' => .bytes,
        else => .fixed,
    };
}

pub fn isText(schema: *const arrow.Schema) bool {
    const name = std.mem.span(schema.format.?);
    return name[name.len - 1] == 'u' and (name.len == 1 or name[0] == 'v') or name[0] == 'U';
}

/// Whether two types are the same down to their names.
pub fn isType(source: *const arrow.Schema, read: *const arrow.Schema) bool {
    if ((source.flags ^ read.flags) & 2 != 0 or source.n_children != read.n_children) return false;
    if (!std.mem.eql(u8, std.mem.span(source.format.?), std.mem.span(read.format.?)) or !std.mem.eql(u8, std.mem.span(source.name.?), std.mem.span(read.name.?))) return false;
    for (0..@intCast(source.n_children)) |i| if (!isType(source.children.?[i], read.children.?[i])) return false;
    return true;
}

/// Whether Arrow and Parquet have the same values of a type, so that `importArray` takes it
/// and `exportBatch` gives it back.
pub fn isPrimitive(schema: *const arrow.Schema) bool {
    const name = std.mem.span(schema.format.?);
    if (name.len == 1) return std.mem.indexOfScalar(u8, "biIlLfgzuZU", name[0]) != null;
    return std.mem.startsWith(u8, name, "w:") or name[0] == 'v';
}

pub fn isUnsigned(schema: *const arrow.Schema) bool {
    const name = std.mem.span(schema.format.?);
    return name.len == 1 and std.mem.indexOfScalar(u8, "CSIL", name[0]) != null;
}

/// How many leaves a type has.
pub fn leafCount(schema: *const arrow.Schema) usize {
    if (schema.n_children == 0) return 1;
    var count: usize = 0;
    for (schema.children.?[0..@intCast(schema.n_children)]) |child| count += leafCount(child);
    return count;
}

/// Whether `read` is the value `source`, whatever the layout of their arrays. `kept` says for
/// each leaf of the table whether `read` has it, and `first` is the first leaf of `source`.
pub fn same(source: Cell, read: Cell, kept: []const bool, first: usize) bool {
    if (source.isNull() or read.isNull()) return source.isNull() and read.isNull();
    const kind = kindOf(source.schema);
    if (kind != kindOf(read.schema)) return false;
    switch (kind) {
        .structure => {
            var leaf = first;
            var k: usize = 0;
            for (0..@intCast(source.array.n_children)) |i| {
                const child = source.child(i);
                const end = leaf + leafCount(child.schema);
                defer leaf = end;
                if (std.mem.indexOfScalar(bool, kept[leaf..end], true) == null) continue;
                if (k == read.array.n_children or !same(child, read.child(k), kept, leaf)) return false;
                k += 1;
            }
            return k == read.array.n_children;
        },
        .list => {
            const from = source.range();
            const to = read.range();
            if (from[1] - from[0] != to[1] - to[0]) return false;
            for (from[0]..from[1], to[0]..) |i, j| if (!same(source.element(i), read.element(j), kept, first)) return false;
            return true;
        },
        .bytes => return std.mem.eql(u8, source.bytes(), read.bytes()),
        .boolean => return source.boolean() == read.boolean(),
        .fixed => return std.mem.eql(u8, source.fixed(), read.fixed()),
    }
}

/// The forms in which a stream gives byte arrays and lists.
pub const Form = struct { large: bool = false, view: bool = false, dictionary: bool = false };

/// Whether `read` is the type in which a Parquet file gives back the type `source`: strings,
/// bytes, and lists in the asked `form`, and times of a zone in UTC. `kept` and `first` are
/// those of `same`.
pub fn isRead(source: *const arrow.Schema, read: *const arrow.Schema, form: Form, kept: []const bool, first: usize) bool {
    if ((source.flags ^ read.flags) & 2 != 0) return false;
    if (form.dictionary) {
        const values = read.dictionary orelse return false;
        return std.mem.eql(u8, std.mem.span(read.format.?), "i") and std.mem.eql(u8, std.mem.span(values.format.?), formatOf(source, .{}));
    }
    if (read.dictionary != null or !std.mem.eql(u8, std.mem.span(read.format.?), formatOf(source, form))) return false;
    const structure = kindOf(source) == .structure;
    const nested: Form = .{ .large = form.large };
    var leaf = first;
    var k: usize = 0;
    for (0..@intCast(source.n_children)) |i| {
        const child = source.children.?[i];
        const end = leaf + leafCount(child);
        defer leaf = end;
        if (std.mem.indexOfScalar(bool, kept[leaf..end], true) == null) continue;
        if (k == read.n_children) return false;
        const other = read.children.?[k];
        if (structure and !std.mem.eql(u8, std.mem.span(child.name.?), std.mem.span(other.name.?))) return false;
        if (!isRead(child, other, nested, kept, leaf)) return false;
        k += 1;
    }
    return k == read.n_children;
}

fn formatOf(source: *const arrow.Schema, form: Form) []const u8 {
    const name = std.mem.span(source.format.?);
    if (kindOf(source) == .bytes) {
        const text = isText(source);
        if (form.view) return if (text) "vu" else "vz";
        if (form.large) return if (text) "U" else "Z";
        return if (text) "u" else "z";
    }
    if (std.mem.eql(u8, name, "+l") or std.mem.eql(u8, name, "+L")) return if (form.large) "+L" else "+l";
    if (!std.mem.startsWith(u8, name, "ts") or name.len == 4) return name;
    return switch (name[2]) {
        'm' => "tsm:UTC",
        'u' => "tsu:UTC",
        else => "tsn:UTC",
    };
}

fn bitAt(bits: [*]const u8, index: usize) bool {
    return bits[index / 8] >> @intCast(index % 8) & 1 == 1;
}

// --- Tests ---

/// An array and its type, for the tests: text in one of its layouts, and lists of it.
const Example = struct {
    schema: arrow.Schema,
    array: arrow.Array,

    fn at(example: *const Example, index: usize) Cell {
        return .{ .schema = &example.schema, .array = &example.array, .index = index };
    }
};

fn strings(arena: std.mem.Allocator, format: [*:0]const u8, values: []const ?[]const u8) !Example {
    const views = format[0] == 'v';
    const validity = try arena.alloc(u8, values.len / 8 + 1);
    @memset(validity, 0);
    var data: std.ArrayList(u8) = .empty;
    const slots = try arena.alloc(u8, (values.len + 1) * 16);
    @memset(slots, 0);
    for (values, 0..) |value, i| {
        const bytes = value orelse "";
        if (value != null) validity[i / 8] |= @as(u8, 1) << @intCast(i % 8);
        if (views) {
            std.mem.writeInt(i32, slots[i * 16 ..][0..4], @intCast(bytes.len), .little);
            if (bytes.len <= 12) @memcpy(slots[i * 16 + 4 ..][0..bytes.len], bytes) else std.mem.writeInt(i32, slots[i * 16 + 12 ..][0..4], @intCast(data.items.len), .little);
        }
        try data.appendSlice(arena, bytes);
        if (!views) std.mem.writeInt(i32, slots[(i + 1) * 4 ..][0..4], @intCast(data.items.len), .little);
    }
    const buffers = try arena.dupe(?*const anyopaque, &.{ validity.ptr, slots.ptr, data.items.ptr });
    return .{ .schema = .{ .format = format, .name = "", .flags = 2 }, .array = .{ .length = @intCast(values.len), .n_buffers = 3, .buffers = buffers.ptr } };
}

fn listOf(arena: std.mem.Allocator, element: *Example, ends: []const i32) !Example {
    const buffers = try arena.dupe(?*const anyopaque, &.{ null, ends.ptr });
    const schemas = try arena.dupe(*arrow.Schema, &.{&element.schema});
    const arrays = try arena.dupe(*arrow.Array, &.{&element.array});
    return .{
        .schema = .{ .format = "+l", .name = "", .n_children = 1, .children = schemas.ptr },
        .array = .{ .length = @intCast(ends.len - 1), .n_buffers = 2, .buffers = buffers.ptr, .n_children = 1, .children = arrays.ptr },
    };
}

test "[unit] - [cells]: values are the same in any layout, and another value, null, or length is seen" {
    var state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer state.deinit();
    const arena = state.allocator();
    const kept = [_]bool{true};
    const values = [_]?[]const u8{ "short", null, "longer than a view holds", "" };
    var plain_values = try strings(arena, "u", &values);
    var views = try strings(arena, "vu", &values);
    for (0..values.len) |i| for (0..values.len) |j| try std.testing.expectEqual(i == j, same(plain_values.at(i), views.at(j), &kept, 0));

    const lists = try listOf(arena, &plain_values, &.{ 0, 1, 3, 4 });
    const others = try listOf(arena, &views, &.{ 0, 1, 2, 4 });
    try std.testing.expect(same(lists.at(0), others.at(0), &kept, 0));
    try std.testing.expect(!same(lists.at(1), others.at(1), &kept, 0));
    try std.testing.expect(!same(lists.at(2), others.at(2), &kept, 0));
}

test "[unit] - [cells]: a filter's comparison keeps what matches a FLOAT in either precision" {
    const tenth: f32 = 0.1;
    const buffers = [_]?*const anyopaque{ null, &tenth };
    const schema: arrow.Schema = .{ .format = "f", .name = "" };
    const array: arrow.Array = .{ .length = 1, .n_buffers = 2, .buffers = &buffers };
    const value: Cell = .{ .schema = &schema, .array = &array, .index = 0 };
    // The FLOAT is a little more than the DOUBLE that is written alike.
    try std.testing.expect(value.matches(.{ .eq = .{ .float = 0.1 } }));
    try std.testing.expect(value.matches(.{ .gt = .{ .float = 0.1 } }));
    try std.testing.expect(!value.matches(.{ .lt = .{ .float = 0.1 } }));
}
