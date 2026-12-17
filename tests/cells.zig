//! The values of Arrow arrays, read from their buffers without the library, so that a check
//! compares what was written with what was read, and not two results of the same code.
//!
//! A `Cell` is one value of an array in any layout that the library gives or takes. Its `index`
//! counts from the start of the buffers. `visit` hands over the values of one leaf, and null for
//! each entry that has none, which is a null at any depth or an empty list.
//!
//! `same` and `isRead` compare a source with what a file gives back for it. `kept` says for each
//! leaf of the table whether it was read, and `first` is the first leaf of the compared field. A
//! file gives back text, bytes, and lists in the `Form` that was asked for, and the times of any
//! zone in UTC.

const std = @import("std");
const zparq = @import("zparq");

const arrow = zparq.arrow;
const Literal = zparq.predicate.Literal;

pub const View = extern struct {
    length: i32,
    prefix: [4]u8,
    buffer: i32,
    offset: i32,

    pub const inlined = 12;
};

pub const Cell = struct {
    schema: *const arrow.Schema,
    array: *const arrow.Array,
    index: usize,

    pub fn of(schema: *const arrow.Schema, array: *const arrow.Array, row: usize) Cell {
        return .{ .schema = schema, .array = array, .index = @as(usize, @intCast(array.offset)) + row };
    }

    pub fn format(cell: Cell) []const u8 {
        return std.mem.span(cell.schema.format.?);
    }

    pub fn at(cell: Cell, index: usize) Cell {
        return .{ .schema = cell.schema, .array = cell.array, .index = index };
    }

    pub fn buffer(cell: Cell, number: usize) [*]const u8 {
        return @ptrCast(cell.array.buffers.?[number].?);
    }

    pub fn validity(cell: Cell) ?[*]const u8 {
        const buffers = cell.array.buffers orelse return null;
        return if (cell.array.n_buffers == 0) null else @ptrCast(buffers[0]);
    }

    pub fn isNull(cell: Cell) bool {
        return !bitAt(cell.validity() orelse return false, cell.index);
    }

    pub fn child(cell: Cell, k: usize) Cell {
        return .of(cell.schema.children.?[k], cell.array.children.?[k], cell.index);
    }

    pub fn element(cell: Cell, j: usize) Cell {
        return .of(cell.schema.children.?[0], cell.array.children.?[0], j);
    }

    pub fn range(cell: Cell) [2]usize {
        const name = cell.schema.format.?;
        const wide = if (name[0] == '+') name[1] == 'L' else name[0] == 'U' or name[0] == 'Z';
        return if (wide) cell.offsets(i64) else cell.offsets(i32);
    }

    fn offsets(cell: Cell, comptime Offset: type) [2]usize {
        const ends: [*]align(1) const Offset = @ptrCast(cell.buffer(1));
        return .{ @intCast(ends[cell.index]), @intCast(ends[cell.index + 1]) };
    }

    pub fn boolean(cell: Cell) bool {
        return bitAt(cell.buffer(1), cell.index);
    }

    pub fn bytes(cell: Cell) []const u8 {
        if (cell.array.dictionary) |dictionary| {
            const indices: [*]align(1) const i32 = @ptrCast(cell.buffer(1));
            return Cell.of(cell.schema.dictionary.?, dictionary, @intCast(indices[cell.index])).bytes();
        }
        if (cell.schema.format.?[0] == 'v') {
            const views: [*]align(1) const View = @ptrCast(cell.buffer(1));
            const view = &views[cell.index];
            const size: usize = @intCast(view.length);
            if (size <= View.inlined) return std.mem.asBytes(view)[4..][0..size];
            return cell.buffer(2 + @as(usize, @intCast(view.buffer)))[@intCast(view.offset)..][0..size];
        }
        const start, const end = cell.range();
        return cell.buffer(2)[start..end];
    }

    pub fn fixed(cell: Cell) []const u8 {
        const width = widthOf(cell.schema).?;
        return cell.buffer(1)[cell.index * width ..][0..width];
    }

    pub fn integer(cell: Cell) ?i128 {
        const name = cell.format();
        if (kindOf(cell.schema) != .fixed or std.mem.indexOfScalar(u8, "nwefg", name[0]) != null) return null;
        const value = cell.fixed();
        return switch (value.len) {
            inline 1, 2, 4, 8 => |width| blk: {
                const bits = std.mem.readInt(@Int(.unsigned, width * 8), value[0..width], .little);
                break :blk if (isUnsigned(cell.schema)) bits else @as(@Int(.signed, width * 8), @bitCast(bits));
            },
            else => std.mem.readInt(i128, value[0..16], .little),
        };
    }

    pub fn float(cell: Cell) ?f64 {
        const name = cell.format();
        if (name.len != 1) return null;
        const value: [*]const u8 = cell.buffer(1);
        return switch (name[0]) {
            'e' => @as(f16, @bitCast(value[cell.index * 2 ..][0..2].*)),
            'f' => @as(f32, @bitCast(value[cell.index * 4 ..][0..4].*)),
            'g' => @bitCast(value[cell.index * 8 ..][0..8].*),
            else => null,
        };
    }

    pub fn isNan(cell: Cell) bool {
        return std.math.isNan(cell.float() orelse return false);
    }

    fn floatPlace(cell: Cell) ?u64 {
        if (cell.float() == null) return null;
        const value = cell.fixed();
        switch (value.len) {
            inline 2, 4, 8 => |width| {
                const Bits = @Int(.unsigned, width * 8);
                const bits = std.mem.readInt(Bits, value[0..width], .little);
                const sign: Bits = 1 << (width * 8 - 1);
                return if (bits & sign != 0) ~bits else bits | sign;
            },
            else => unreachable,
        }
    }

    pub fn precedes(cell: Cell, other: Cell) bool {
        if (cell.floatPlace()) |place| return place < other.floatPlace().?;
        if (cell.integer()) |value| return value < other.integer().?;
        return switch (kindOf(cell.schema)) {
            .boolean => !cell.boolean() and other.boolean(),
            .bytes => std.mem.order(u8, cell.bytes(), other.bytes()) == .lt,
            else => std.mem.order(u8, cell.fixed(), other.fixed()) == .lt,
        };
    }

    pub fn plain(cell: Cell, physical: zparq.PhysicalType, length: usize, out: *[16]u8) []const u8 {
        switch (physical) {
            .boolean => out[0] = @intFromBool(cell.boolean()),
            .int32 => std.mem.writeInt(u32, out[0..4], @truncate(@as(u128, @bitCast(cell.integer().?))), .little),
            .int64 => std.mem.writeInt(u64, out[0..8], @truncate(@as(u128, @bitCast(cell.integer().?))), .little),
            .byte_array => return cell.bytes(),
            else => {
                const value = cell.integer() orelse return cell.fixed();
                std.mem.writeInt(i128, out, value, .big);
                return out[16 - length ..];
            },
        }
        return out[0 .. physical.fixedWidth(0) orelse 1];
    }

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

pub fn widthOf(schema: *const arrow.Schema) ?usize {
    const name = std.mem.span(schema.format.?);
    if (std.mem.cutPrefix(u8, name, "w:")) |width| return std.fmt.parseInt(usize, width, 10) catch null;
    if (std.mem.startsWith(u8, name, "d:")) return 16;
    if (std.mem.eql(u8, name, "tdD") or std.mem.eql(u8, name, "tts") or std.mem.eql(u8, name, "ttm")) return 4;
    return switch (name[0]) {
        'c', 'C' => 1,
        's', 'S', 'e' => 2,
        'i', 'I', 'f' => 4,
        'l', 'L', 'g', 't' => 8,
        else => null,
    };
}

pub fn isText(schema: *const arrow.Schema) bool {
    const name = std.mem.span(schema.format.?);
    return name[name.len - 1] == 'u' and (name.len == 1 or name[0] == 'v') or name[0] == 'U';
}

pub fn isType(source: *const arrow.Schema, read: *const arrow.Schema) bool {
    if ((source.flags ^ read.flags) & 2 != 0 or source.n_children != read.n_children) return false;
    if (!std.mem.eql(u8, std.mem.span(source.format.?), std.mem.span(read.format.?)) or !std.mem.eql(u8, std.mem.span(source.name.?), std.mem.span(read.name.?))) return false;
    for (0..@intCast(source.n_children)) |i| if (!isType(source.children.?[i], read.children.?[i])) return false;
    return true;
}

pub fn isPrimitive(schema: *const arrow.Schema) bool {
    const name = std.mem.span(schema.format.?);
    if (name.len == 1) return std.mem.indexOfScalar(u8, "biIlLfgzuZU", name[0]) != null;
    return std.mem.startsWith(u8, name, "w:") or name[0] == 'v';
}

pub fn isUnsigned(schema: *const arrow.Schema) bool {
    const name = std.mem.span(schema.format.?);
    return name.len == 1 and std.mem.indexOfScalar(u8, "CSIL", name[0]) != null;
}

pub fn leafCount(schema: *const arrow.Schema) usize {
    if (schema.n_children == 0) return 1;
    var count: usize = 0;
    for (schema.children.?[0..@intCast(schema.n_children)]) |child| count += leafCount(child);
    return count;
}

pub fn difference(source: Cell, read: Cell, rows: usize, kept: ?[]const bool) ?usize {
    return firstOther(source, read, rows, kept, 0);
}

pub fn same(source: Cell, read: Cell, kept: ?[]const bool, first: usize) bool {
    return firstOther(source, read, 1, kept, first) == null;
}

fn firstOther(source: Cell, read: Cell, count: usize, kept: ?[]const bool, first: usize) ?usize {
    const kind = kindOf(source.schema);
    const width = if (kind == .fixed) widthOf(source.schema) else null;
    const alike = kind == kindOf(read.schema) and (kind != .fixed or width == widthOf(read.schema));
    return for (0..count) |i| {
        const a = source.at(source.index + i);
        const b = read.at(read.index + i);
        if (a.isNull() and b.isNull()) continue;
        if (a.isNull() or b.isNull() or !alike) break i;
        const equal = switch (kind) {
            .structure => sameFields(a, b, kept, first),
            .list => sameElements(a, b, kept, first),
            .bytes => std.mem.eql(u8, a.bytes(), b.bytes()),
            .boolean => a.boolean() == b.boolean(),
            .fixed => std.mem.eql(u8, a.buffer(1)[a.index * width.? ..][0..width.?], b.buffer(1)[b.index * width.? ..][0..width.?]),
        };
        if (!equal) break i;
    } else null;
}

fn sameElements(source: Cell, read: Cell, kept: ?[]const bool, first: usize) bool {
    const from = source.range();
    const to = read.range();
    const count = from[1] - from[0];
    return count == to[1] - to[0] and firstOther(source.element(from[0]), read.element(to[0]), count, kept, first) == null;
}

fn sameFields(source: Cell, read: Cell, kept: ?[]const bool, first: usize) bool {
    var leaf = first;
    var k: usize = 0;
    for (0..@intCast(source.array.n_children)) |i| {
        const child = source.child(i);
        const end = leaf + leafCount(child.schema);
        defer leaf = end;
        if (!isKept(kept, leaf, end)) continue;
        if (k == read.array.n_children or !same(child, read.child(k), kept, leaf)) return false;
        k += 1;
    }
    return k == read.array.n_children;
}

fn isKept(kept: ?[]const bool, first: usize, end: usize) bool {
    return std.mem.indexOfScalar(bool, (kept orelse return true)[first..end], true) != null;
}

pub fn countsNulls(schema: *const arrow.Schema, array: *const arrow.Array) bool {
    var nulls: i64 = 0;
    for (0..@intCast(array.length)) |row| nulls += @intFromBool(Cell.of(schema, array, row).isNull());
    if (array.null_count != -1 and array.null_count != nulls) return false;
    return for (0..@intCast(array.n_children)) |k| {
        if (!countsNulls(schema.children.?[k], array.children.?[k])) break false;
    } else true;
}

pub const Form = struct { large: bool = false, view: bool = false, dictionary: bool = false };

pub fn isRead(source: *const arrow.Schema, read: *const arrow.Schema, form: Form, kept: ?[]const bool, first: usize) bool {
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
        if (!isKept(kept, leaf, end)) continue;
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

pub fn bitAt(bits: [*]const u8, index: usize) bool {
    return bits[index / 8] >> @intCast(index % 8) & 1 == 1;
}

// --- Tests ---

const Typed = @import("support.zig").Typed;

test "[unit] - [cells]: values are the same in any layout, and another value, null, or length is seen" {
    var state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer state.deinit();
    const arena = state.allocator();
    const values = [_]?[]const u8{ "short", null, "longer than a view holds", "" };
    var layouts: [6]*Typed = undefined;
    for (&layouts, [_][*:0]const u8{ "u", "U", "z", "Z", "vu", "vz" }) |*layout, format| layout.* = try .texts(arena, format, "", &values);
    for (layouts) |a| for (layouts) |b| for (0..values.len) |i| for (0..values.len) |j| {
        try std.testing.expectEqual(i == j, same(.of(&a.schema, &a.array, i), .of(&b.schema, &b.array, j), null, 0));
    };
    const lists: *Typed = try .make(arena, "+l", "", 3, &.{ null, &[_]i32{ 0, 1, 3, 4 } }, .{ .children = layouts[0..1] });
    const others: *Typed = try .make(arena, "+L", "", 3, &.{ null, &[_]i64{ 0, 1, 2, 4 } }, .{ .children = layouts[4..5] });
    for ([_]bool{ true, false, false }, 0..) |equal, row| try std.testing.expectEqual(equal, same(.of(&lists.schema, &lists.array, row), .of(&others.schema, &others.array, row), null, 0));
    try std.testing.expectEqual(1, difference(.of(&lists.schema, &lists.array, 0), .of(&others.schema, &others.array, 0), 3, null));
    try std.testing.expect(countsNulls(&lists.schema, &lists.array));
    layouts[0].array.null_count = 2;
    try std.testing.expect(!countsNulls(&lists.schema, &lists.array));
}

test "[unit] - [cells]: a filter's comparison keeps what matches a FLOAT in either precision" {
    const tenth: f32 = 0.1;
    const buffers = [_]?*const anyopaque{ null, &tenth };
    const schema: arrow.Schema = .{ .format = "f", .name = "" };
    const array: arrow.Array = .{ .length = 1, .n_buffers = 2, .buffers = &buffers };
    const value: Cell = .{ .schema = &schema, .array = &array, .index = 0 };
    try std.testing.expect(value.matches(.{ .eq = .{ .float = 0.1 } }));
    try std.testing.expect(value.matches(.{ .gt = .{ .float = 0.1 } }));
    try std.testing.expect(!value.matches(.{ .lt = .{ .float = 0.1 } }));
}
