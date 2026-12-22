//! Tables of Zig structs: `TableWriter` makes a column of each field of a struct, and `TableReader`
//! makes rows of it from the columns of those names.
//!
//! All about a type is settled when the program is compiled. `kindOf` says what a type is stored
//! as, or refuses it, `Description` holds its Arrow schema, and a leaf column is the path of
//! fields that leads to it. A `Source` hands the column writers one block of rows of one column at
//! a time, read from the memory of the program. Only `append` copies rows, into a small buffer.
//!
//! The reader works on Arrow arrays. A `Column` knows where the file holds a field and in which
//! type, and fills that field in a block of rows. Texts stay where the arrays have them, and so do
//! lists of numbers that the file stores in the type of the struct.

const std = @import("std");

const arrow = @import("arrow.zig");
const bits = @import("bits.zig");
const compat = @import("compat.zig");
const encodings = @import("encodings.zig");
const reader_mod = @import("reader.zig");
const records = @import("records.zig");
const writer_mod = @import("writer.zig");

const namesOf = std.meta.fieldNames;

const quota = 1_000_000;

// --- Types ---

pub const Binary = struct { bytes: []const u8 };

pub const ByteList = struct { items: []const u8 };

const Kind = enum { boolean, fixed, bytes, list, group };

fn Present(comptime T: type) type {
    return if (@typeInfo(T) == .optional) @typeInfo(T).optional.child else T;
}

fn kindOf(comptime T: type) Kind {
    if (T == []const u8 or T == Binary) return .bytes;
    if (T == ByteList) return .list;
    switch (@typeInfo(T)) {
        .bool => return .boolean,
        .int => |int| if (int.bits == 8 or int.bits == 16 or int.bits == 32 or int.bits == 64) return .fixed,
        .float => |float| if (float.bits == 32 or float.bits == 64) return .fixed,
        .array => |array| if (array.len > 0 and T == [array.len]u8) return .fixed,
        .@"enum" => if (isExhaustive(T)) return .bytes,
        .pointer => |pointer| if (pointer.child != u8 and T == []const pointer.child) return .list,
        .@"struct" => |container| {
            if (container.layout == .@"packed") @compileError("the fields of a packed struct share bytes, so " ++ @typeName(T) ++ " has no columns; an integer of its size does");
            if (namesOf(T).len > 0) return .group;
        },
        else => {},
    }
    @compileError("no column holds the type " ++ @typeName(T) ++ "; docs/api.md lists those that have one");
}

fn checkRow(comptime Row: type) void {
    @setEvalBranchQuota(quota);
    if (@typeInfo(Row) != .@"struct" or kindOf(Row) != .group) @compileError("a row is a struct with a field for each column, not " ++ @typeName(Row));
    checkFields(Row, &.{});
}

fn checkFields(comptime T: type, comptime holders: []const type) void {
    const Value = Present(T);
    if (kindOf(Value) == .list) checkFields(Item(Value), holders);
    if (kindOf(Value) != .group) return;
    for (holders) |Holder| if (Holder == Value) @compileError("a table has a fixed number of columns, but " ++ @typeName(Value) ++ " holds itself");
    for (namesOf(Value)) |name| {
        const Held = @FieldType(Value, name);
        if (@offsetOf(Value, name) % @alignOf(Held) != 0 or @alignOf(Value) < @alignOf(Held)) @compileError("the field " ++ name ++ " of " ++ @typeName(Value) ++ " lacks the alignment of its type");
        checkFields(Held, holders ++ &[_]type{Value});
    }
}

fn isExhaustive(comptime E: type) bool {
    const info = @typeInfo(E).@"enum";
    return if (@hasField(@TypeOf(info), "is_exhaustive")) info.is_exhaustive else info.mode == .exhaustive;
}

fn Item(comptime T: type) type {
    return if (T == ByteList) u8 else std.meta.Elem(T);
}

fn itemsOf(list: anytype) []const Item(@TypeOf(list)) {
    return if (@TypeOf(list) == ByteList) list.items else list;
}

fn bytesOf(value: anytype) []const u8 {
    const T = @TypeOf(value);
    if (T == Binary) return value.bytes;
    if (T == []const u8) return value;
    const count = comptime namesOf(T).len;
    const names: ?[count][]const u8 = comptime blk: {
        var listed: [count][]const u8 = undefined;
        for (std.enums.values(T), &listed, 0..) |each, *name, i| if (compat.enumToInt(each) == i) {
            name.* = @tagName(each);
        } else break :blk null;
        break :blk listed;
    };
    return if (names) |listed| listed[compat.enumToInt(value)] else @tagName(value);
}

fn formatOf(comptime T: type) [:0]const u8 {
    return switch (kindOf(T)) {
        .boolean => "b",
        .bytes => if (T == Binary) "z" else "u",
        .list => "+l",
        .group => "+s",
        .fixed => if (@typeInfo(T) == .array) std.fmt.comptimePrint("w:{d}", .{@sizeOf(T)}) else if (@typeInfo(T) == .float) (if (T == f32) "f" else "g") else switch (@bitSizeOf(T)) {
            8 => if (isSigned(T)) "c" else "C",
            16 => if (isSigned(T)) "s" else "S",
            32 => if (isSigned(T)) "i" else "I",
            else => if (isSigned(T)) "l" else "L",
        },
    };
}

fn isSigned(comptime T: type) bool {
    return @typeInfo(T).int.signedness == .signed;
}

fn ForEachField(comptime T: type, comptime Of: fn (type) type) type {
    @setEvalBranchQuota(quota);
    var types: [namesOf(T).len]type = undefined;
    for (namesOf(T), &types) |name, *place| place.* = Of(@FieldType(T, name));
    return @Tuple(&types);
}

fn childCount(comptime T: type) usize {
    return switch (kindOf(T)) {
        .list => 1,
        .group => namesOf(T).len,
        else => 0,
    };
}

fn Description(comptime T: type, comptime title: [:0]const u8) type {
    const Value = Present(T);
    return struct {
        var children: [childCount(Value)]*arrow.Schema = blk: {
            @setEvalBranchQuota(quota);
            var list: [childCount(Value)]*arrow.Schema = undefined;
            if (kindOf(Value) == .list) list[0] = &Description(Item(Value), "element").schema;
            if (kindOf(Value) == .group) for (namesOf(Value), &list) |name, *place| {
                place.* = &Description(@FieldType(Value, name), name).schema;
            };
            break :blk list;
        };
        var schema: arrow.Schema = .{ .format = formatOf(Value), .name = title, .flags = if (T == Value) 0 else 2, .n_children = children.len, .children = &children };
    };
}

// --- Leaves ---

const Path = []const usize;

fn leavesOf(comptime T: type) []const Path {
    const Value = Present(T);
    return switch (kindOf(Value)) {
        .boolean, .fixed, .bytes => &.{&.{}},
        .list => leavesOf(Item(Value)),
        .group => comptime blk: {
            var paths: []const Path = &.{};
            for (namesOf(Value), 0..) |name, i| for (leavesOf(@FieldType(Value, name))) |path| {
                paths = paths ++ &[_]Path{&[_]usize{i} ++ path};
            };
            break :blk paths;
        },
    };
}

fn Field(comptime T: type, comptime index: usize) type {
    return @FieldType(T, namesOf(T)[index]);
}

fn Leaf(comptime T: type, comptime path: Path) type {
    const Value = Present(T);
    return switch (kindOf(Value)) {
        .boolean, .fixed, .bytes => Value,
        .list => Leaf(Item(Value), path),
        .group => if (path.len == 0) Value else Leaf(Field(Value, path[0]), path[1..]),
    };
}

const Depth = struct { definition: u16 = 0, repetition: u16 = 0 };

fn depthOf(comptime T: type, comptime path: Path) Depth {
    const Value = Present(T);
    var depth: Depth = switch (kindOf(Value)) {
        .boolean, .fixed, .bytes => .{},
        .list => depthOf(Item(Value), path),
        .group => depthOf(Field(Value, path[0]), path[1..]),
    };
    if (kindOf(Value) == .list) depth = .{ .definition = depth.definition + 1, .repetition = depth.repetition + 1 };
    if (T != Value) depth.definition += 1;
    return depth;
}

fn isNested(comptime T: type, comptime path: Path) bool {
    const depth = depthOf(T, path);
    return depth.definition > 1 or depth.repetition > 0;
}

fn Stored(comptime T: type) type {
    if (T == bool) return u8;
    return if (@sizeOf(T) < 4 and @typeInfo(T) != .array) i32 else T;
}

fn slotBytes(comptime T: type) usize {
    return if (kindOf(T) == .bytes) 4 else @sizeOf(Stored(T));
}

// --- Writing ---

const block_rows = 1024;

const block_bytes = 1024 * 1024;

const copied_bytes = 128 * 1024;

fn rowsWithin(comptime Row: type, comptime most: usize) usize {
    return @min(most, @max(16, 256 * 1024 / @max(1, @sizeOf(Row))));
}

const SourceError = error{ OutOfMemory, InvalidBatch };

fn Strided(comptime T: type) type {
    return struct {
        first: [*]const u8,
        step: usize,

        fn at(values: @This(), i: usize) *const T {
            return @ptrCast(@alignCast(values.first + i * values.step));
        }

        fn from(values: @This(), row: usize) @This() {
            return .{ .first = values.first + row * values.step, .step = values.step };
        }
    };
}

const Scratch = struct {
    allocator: std.mem.Allocator,
    validity: [block_rows / 8]u8 = undefined,
    offsets: [block_rows + 1]u32 = undefined,
    values: std.array_list.Aligned(u8, .@"16") = .empty,
    entries: reader_mod.LeafEntries = .{},

    fn deinit(scratch: *Scratch) void {
        scratch.values.deinit(scratch.allocator);
        scratch.entries.deinit(scratch.allocator);
    }

    fn flat(scratch: *Scratch, comptime T: type, comptime path: Path, values: Strided(T), count: usize) SourceError!reader_mod.FlatRows {
        @setEvalBranchQuota(quota);
        const Value = Leaf(T, path);
        const nullable = comptime depthOf(T, path).definition > 0;
        scratch.values.clearRetainingCapacity();
        var rows: reader_mod.FlatRows = .{ .len = count, .values = undefined };
        if (nullable) rows.validity = scratch.validity[0 .. (count + 7) / 8];
        switch (comptime kindOf(Value)) {
            .fixed => {
                if (T == Value and Stored(T) == T and values.step == @sizeOf(T)) {
                    rows.values = .{ .fixed = values.first[0 .. count * @sizeOf(T)] };
                    return rows;
                }
                const slots = try scratch.slotsOf(Stored(Value), count);
                rows.nulls = scratch.gather(T, path, values, slots);
                rows.values = .{ .fixed = std.mem.sliceAsBytes(slots) };
            },
            .boolean => {
                const slots = try scratch.slotsOf(u8, count + (count + 7) / 8);
                rows.nulls = scratch.gather(T, path, values, slots[0..count]);
                const bitmap = slots[count..];
                @memset(bitmap, 0);
                for (slots[0..count], 0..) |slot, i| bitmap[i / 8] |= slot << @intCast(i % 8);
                rows.values = .{ .boolean = .{ .bitmap = bitmap, .start = 0 } };
            },
            .bytes => {
                const slices = try scratch.slotsOf([]const u8, count);
                rows.nulls = try scratch.gatherSlices(T, path, values, slices);
                rows.values = .{ .slices = .{ .offsets = scratch.offsets[0 .. count + 1], .values = slices, .unchecked_text = Value == []const u8 } };
            },
            .list, .group => comptime unreachable,
        }
        return rows;
    }

    fn slotsOf(scratch: *Scratch, comptime T: type, count: usize) error{OutOfMemory}![]T {
        try scratch.values.resize(scratch.allocator, count * @sizeOf(T));
        return @alignCast(std.mem.bytesAsSlice(T, scratch.values.items));
    }

    fn gather(scratch: *Scratch, comptime T: type, comptime path: Path, values: Strided(T), slots: anytype) usize {
        if (comptime depthOf(T, path).definition == 0) {
            for (slots, 0..) |*slot, i| slot.* = storedOf(load(T, path, values.at(i)).?);
            return 0;
        }
        var present: usize = 0;
        var start: usize = 0;
        while (start < slots.len) : (start += 8) {
            var marks: u8 = 0;
            for (slots[start..@min(start + 8, slots.len)], 0..) |*slot, i| {
                const found = load(T, path, values.at(start + i));
                slot.* = if (found) |value| storedOf(value) else std.mem.zeroes(@TypeOf(slot.*));
                marks |= @as(u8, @intFromBool(found != null)) << @intCast(i);
            }
            scratch.validity[start / 8] = marks;
            present += @popCount(marks);
        }
        return slots.len - present;
    }

    fn gatherSlices(scratch: *Scratch, comptime T: type, comptime path: Path, values: Strided(T), slices: [][]const u8) SourceError!usize {
        const nullable = comptime depthOf(T, path).definition > 0;
        if (nullable) @memset(scratch.validity[0 .. (slices.len + 7) / 8], 0);
        const offsets = scratch.offsets[0 .. slices.len + 1];
        offsets[0] = 0;
        var end: usize = 0;
        var nulls: usize = 0;
        for (slices, offsets[1..], 0..) |*slice, *offset, i| {
            const found = reach(T, path, values.at(i));
            slice.* = if (found) |value| bytesOf(value.*) else "";
            if (nullable) scratch.validity[i / 8] |= @as(u8, @intFromBool(found != null)) << @intCast(i % 8);
            nulls += @intFromBool(found == null);
            end += slice.len;
            offset.* = std.math.cast(u32, end) orelse return error.InvalidBatch;
        }
        return nulls;
    }

    fn nested(scratch: *Scratch, comptime T: type, comptime path: Path, values: Strided(T), count: usize) SourceError!reader_mod.NestedRows {
        @setEvalBranchQuota(quota);
        const entries = &scratch.entries;
        entries.clear();
        if (comptime listsBelow(T, path)) {
            for (0..count) |i| try scratch.walk(T, path, .{}, values.at(i), 0);
        } else {
            for (try entries.def_levels.addManyAsSlice(scratch.allocator, count), 0..) |*level, i| {
                const reached, const value = reachLevel(T, path, 0, values.at(i));
                level.* = reached;
                if (value) |present| try scratch.addValue(present.*);
            }
        }
        entries.row_count = count;
        return entries.rows();
    }

    fn addValue(scratch: *Scratch, value: anytype) SourceError!void {
        const T = @TypeOf(value);
        const allocator = scratch.allocator;
        const entries = &scratch.entries;
        entries.values += 1;
        if (comptime kindOf(T) != .bytes) return entries.plain.appendSlice(allocator, std.mem.asBytes(&storedOf(value)));
        const bytes = bytesOf(value);
        if (T == []const u8 and !bits.isAscii(bytes) and !bits.isUtf8(bytes)) return error.InvalidBatch;
        const size = std.math.cast(u32, bytes.len) orelse return error.InvalidBatch;
        const out = try entries.plain.addManyAsSlice(allocator, 4 + bytes.len);
        std.mem.writeInt(u32, out[0..4], size, .little);
        encodings.copyBytes(out[4..], bytes);
    }

    fn walk(scratch: *Scratch, comptime T: type, comptime path: Path, comptime depth: Depth, value: *const T, repetition: u16) SourceError!void {
        @setEvalBranchQuota(quota);
        const entries = &scratch.entries;
        const above = depth.definition;
        if (@typeInfo(T) == .optional) {
            if (value.*) |*present| return scratch.walk(Present(T), path, .{ .definition = above + 1, .repetition = depth.repetition }, present, repetition);
            return scratch.addLevel(above, repetition);
        }
        switch (comptime kindOf(T)) {
            .boolean, .fixed, .bytes => {
                try scratch.addLevel(above, repetition);
                try scratch.addValue(value.*);
            },
            .list => {
                const items = itemsOf(value.*);
                if (items.len == 0) return scratch.addLevel(above, repetition);
                const inner: Depth = .{ .definition = above + 1, .repetition = depth.repetition + 1 };
                if (comptime isPlain(Item(T))) {
                    try scratch.addLevel(inner.definition, repetition);
                    try entries.def_levels.appendNTimes(scratch.allocator, inner.definition, items.len - 1);
                    try entries.rep_levels.appendNTimes(scratch.allocator, inner.repetition, items.len - 1);
                    try entries.plain.appendSlice(scratch.allocator, std.mem.sliceAsBytes(items));
                    entries.values += items.len;
                } else for (items, 0..) |*item, i| {
                    try scratch.walk(Item(T), path, inner, item, if (i == 0) repetition else inner.repetition);
                }
            },
            .group => {
                const name = comptime namesOf(T)[path[0]];
                try scratch.walk(@FieldType(T, name), path[1..], depth, &@field(value, name), repetition);
            },
        }
    }

    inline fn addLevel(scratch: *Scratch, definition: u16, repetition: u16) error{OutOfMemory}!void {
        const entries = &scratch.entries;
        try entries.def_levels.append(scratch.allocator, definition);
        try entries.rep_levels.append(scratch.allocator, repetition);
    }
};

fn isPlain(comptime T: type) bool {
    return @typeInfo(T) != .optional and kindOf(T) == .fixed and Stored(T) == T;
}

inline fn storedOf(value: anytype) Stored(@TypeOf(value)) {
    return if (@TypeOf(value) == bool) @intFromBool(value) else value;
}

fn reach(comptime T: type, comptime path: Path, value: *const T) ?*const Leaf(T, path) {
    if (@typeInfo(T) == .optional) return if (value.*) |*present| reach(Present(T), path, present) else null;
    if (path.len == 0) return value;
    const name = comptime namesOf(T)[path[0]];
    return reach(@FieldType(T, name), path[1..], &@field(value, name));
}

inline fn reachLevel(comptime T: type, comptime path: Path, above: u16, value: *const T) struct { u16, ?*const Leaf(T, path) } {
    if (@typeInfo(T) == .optional) return if (value.*) |*present| reachLevel(Present(T), path, above + 1, present) else .{ above, null };
    if (path.len == 0) return .{ above, value };
    const name = comptime namesOf(T)[path[0]];
    return reachLevel(@FieldType(T, name), path[1..], above, &@field(value, name));
}

inline fn load(comptime T: type, comptime path: Path, value: *const T) ?Leaf(T, path) {
    if (path.len == 0) return value.*;
    return if (reach(T, path[0 .. path.len - 1], value)) |group| @field(group, namesOf(@TypeOf(group.*))[path[path.len - 1]]) else null;
}

fn listsBelow(comptime T: type, comptime path: Path) bool {
    return depthOf(T, path).repetition > 0;
}

fn entryCost(comptime T: type, comptime path: Path, comptime repeated: bool) usize {
    const levels = if (repeated or listsBelow(T, path)) 4 else 2;
    return if (listsBelow(T, path)) levels else levels + 1 + slotBytes(Leaf(T, path));
}

fn nestedCost(comptime T: type, comptime path: Path, comptime repeated: bool, value: *const T) usize {
    @setEvalBranchQuota(quota);
    if (comptime !listsBelow(T, path) and kindOf(Leaf(T, path)) != .bytes) return comptime entryCost(T, path, repeated);
    if (@typeInfo(T) == .optional) return if (value.*) |*present| nestedCost(Present(T), path, repeated, present) else comptime entryCost(T, path, repeated);
    switch (comptime kindOf(T)) {
        .boolean, .fixed => comptime unreachable,
        .bytes => return (comptime entryCost(T, path, repeated)) + bytesOf(value.*).len,
        .list => {
            const items = itemsOf(value.*);
            if (items.len == 0) return comptime entryCost(T, path, true);
            if (comptime !listsBelow(Item(T), path) and kindOf(Leaf(T, path)) != .bytes) return items.len * (comptime entryCost(Item(T), path, true));
            var total: usize = 0;
            for (items) |*item| total += nestedCost(Item(T), path, true, item);
            return total;
        },
        .group => {
            const name = comptime namesOf(T)[path[0]];
            return nestedCost(@FieldType(T, name), path[1..], repeated, &@field(value, name));
        },
    }
}

fn Source(comptime Row: type) type {
    const names = namesOf(Row);
    return struct {
        const Self = @This();
        const Fields = ForEachField(Row, Strided);

        fields: Fields,
        scratch: *Scratch,
        row_bytes: usize,

        fn ofRows(rows: []const Row, scratch: *Scratch, row_bytes: usize) Self {
            @setEvalBranchQuota(quota);
            var fields: Fields = undefined;
            inline for (names, &fields) |name, *field| field.* = .{ .first = @as([*]const u8, @ptrCast(rows.ptr)) + @offsetOf(Row, name), .step = @sizeOf(Row) };
            return .{ .fields = fields, .scratch = scratch, .row_bytes = row_bytes };
        }

        fn ofColumns(columns: Columns(Row), scratch: *Scratch, row_bytes: usize) Self {
            @setEvalBranchQuota(quota);
            var fields: Fields = undefined;
            inline for (names, &fields) |name, *field| field.* = .{ .first = @ptrCast(@field(columns, name).ptr), .step = @sizeOf(@FieldType(Row, name)) };
            return .{ .fields = fields, .scratch = scratch, .row_bytes = row_bytes };
        }

        pub fn take(source: Self, row: usize, most: usize) error{}![2]usize {
            var count = @min(most, block_rows);
            while (true) : (count /= 2) {
                const cost = source.costOf(row, count);
                if (cost <= block_bytes or count == 1) return .{ count, cost };
            }
        }

        fn costOf(source: Self, row: usize, count: usize) usize {
            @setEvalBranchQuota(quota);
            var cost = count *| source.row_bytes;
            inline for (names, source.fields) |name, field| {
                const T = @FieldType(Row, name);
                inline for (comptime leavesOf(T)) |path| {
                    if (comptime isNested(T, path)) {
                        for (row..row + count) |i| cost +|= nestedCost(T, path, false, field.at(i));
                    } else if (comptime kindOf(Leaf(T, path)) == .bytes) {
                        for (row..row + count) |i| cost +|= if (reach(T, path, field.at(i))) |value| bytesOf(value.*).len else 0;
                    }
                }
            }
            return cost;
        }

        pub fn give(source: Self, chunk: *writer_mod.ChunkWriter, out: *writer_mod.FileOutput, leaf: usize, row: usize, count: usize) (writer_mod.ChunkError || SourceError)!void {
            @setEvalBranchQuota(quota);
            comptime var number = 0;
            inline for (names, source.fields) |name, field| {
                const T = @FieldType(Row, name);
                inline for (comptime leavesOf(T)) |path| {
                    if (leaf == number) {
                        if (comptime isNested(T, path)) return chunk.addRecords(out, try source.scratch.nested(T, path, field.from(row), count));
                        return chunk.addRows(out, try source.scratch.flat(T, path, field.from(row), count));
                    }
                    number += 1;
                }
            }
            unreachable;
        }
    };
}

fn varies(comptime T: type) bool {
    const Value = Present(T);
    return switch (kindOf(Value)) {
        .boolean, .fixed => false,
        .bytes => @typeInfo(Value) != .@"enum",
        .list => true,
        .group => for (namesOf(Value)) |name| {
            if (varies(@FieldType(Value, name))) break true;
        } else false,
    };
}

fn spaceOf(comptime T: type, value: *const T) usize {
    @setEvalBranchQuota(quota);
    if (comptime !varies(T)) return 0;
    if (@typeInfo(T) == .optional) return if (value.*) |*present| spaceOf(Present(T), present) else 0;
    var total: usize = 0;
    switch (comptime kindOf(T)) {
        .boolean, .fixed => comptime unreachable,
        .bytes => total = bytesOf(value.*).len,
        .list => {
            const items = itemsOf(value.*);
            total = items.len * @sizeOf(Item(T)) + @alignOf(Item(T)) - 1;
            if (comptime varies(Item(T))) for (items) |*item| {
                total += spaceOf(Item(T), item);
            };
        },
        .group => inline for (comptime namesOf(T)) |name| {
            total += spaceOf(@FieldType(T, name), &@field(value, name));
        },
    }
    return total;
}

fn moveInto(comptime T: type, value: *T, room: *std.heap.FixedBufferAllocator) void {
    @setEvalBranchQuota(quota);
    if (comptime !varies(T)) return;
    if (@typeInfo(T) == .optional) return if (value.*) |*present| moveInto(Present(T), present, room);
    switch (comptime kindOf(T)) {
        .boolean, .fixed => comptime unreachable,
        .bytes => {
            const bytes = bytesOf(value.*);
            const copy = room.buffer[room.end_index..][0..bytes.len];
            room.end_index += bytes.len;
            encodings.copyBytes(copy, bytes);
            if (T == Binary) value.bytes = copy else value.* = copy;
        },
        .list => {
            const items = itemsOf(value.*);
            const copy = room.allocator().alloc(Item(T), items.len) catch unreachable;
            @memcpy(copy, items);
            for (copy) |*item| moveInto(Item(T), item, room);
            if (T == ByteList) value.items = copy else value.* = copy;
        },
        .group => inline for (comptime namesOf(T)) |name| moveInto(@FieldType(T, name), &@field(value, name), room),
    }
}

pub fn Columns(comptime Row: type) type {
    @setEvalBranchQuota(quota);
    comptime checkRow(Row);
    const names = namesOf(Row);
    var types: [names.len]type = undefined;
    for (names, &types) |name, *place| place.* = []const @FieldType(Row, name);
    return @Struct(.auto, null, names, &types, &@splat(.{}));
}

pub fn TableWriter(comptime Row: type) type {
    comptime checkRow(Row);
    const names = namesOf(Row);
    return struct {
        const Self = @This();
        const held_rows = rowsWithin(Row, block_rows);

        writer: writer_mod.RecordWriter,
        scratch: Scratch,
        held: std.ArrayList(Row) = .empty,
        copied: std.heap.FixedBufferAllocator = .init(&.{}),

        pub fn init(allocator: std.mem.Allocator, sink: *std.Io.Writer, options: writer_mod.RecordWriterOptions) writer_mod.RecordWriteError!Self {
            return .{ .writer = try .init(allocator, sink, &Description(Row, "").schema, options), .scratch = .{ .allocator = allocator } };
        }

        pub fn deinit(table: *Self) void {
            const allocator = table.scratch.allocator;
            table.held.deinit(allocator);
            allocator.free(table.copied.buffer);
            table.scratch.deinit();
            table.writer.deinit();
            table.* = undefined;
        }

        pub fn append(table: *Self, row: Row) writer_mod.RecordWriteError!void {
            if (table.writer.groups.state != .open) return error.InvalidState;
            errdefer table.writer.groups.state = .failed;
            const space = spaceOf(Row, &row);
            if (table.held.items.len == table.held.capacity or space > table.copied.buffer.len - table.copied.end_index) try table.makeRoom(space);
            if (space > copied_bytes) return table.write(1, .ofRows((&row)[0..1], &table.scratch, table.rowBytes()));
            const held = table.held.addOneAssumeCapacity();
            held.* = row;
            moveInto(Row, held, &table.copied);
        }

        pub fn appendSlice(table: *Self, rows: []const Row) writer_mod.RecordWriteError!void {
            if (rows.len < held_rows / 8) {
                for (rows) |row| try table.append(row);
                return;
            }
            try table.writeHeld();
            try table.write(rows.len, .ofRows(rows, &table.scratch, table.rowBytes()));
        }

        pub fn appendColumns(table: *Self, columns: Columns(Row)) writer_mod.RecordWriteError!void {
            @setEvalBranchQuota(quota);
            const count = @field(columns, names[0]).len;
            inline for (names) |name| if (@field(columns, name).len != count) return error.RowCountMismatch;
            try table.writeHeld();
            try table.write(count, .ofColumns(columns, &table.scratch, table.rowBytes()));
        }

        pub fn setKeyValue(table: *Self, key: []const u8, value: ?[]const u8) writer_mod.RecordWriteError!void {
            try table.writer.setKeyValue(key, value);
        }

        pub fn flush(table: *Self) writer_mod.RecordWriteError!void {
            try table.writeHeld();
            try table.writer.flush();
        }

        pub fn finish(table: *Self) writer_mod.RecordWriteError!void {
            try table.writeHeld();
            try table.writer.finish();
        }

        fn makeRoom(table: *Self, space: usize) writer_mod.RecordWriteError!void {
            try table.writeHeld();
            const allocator = table.scratch.allocator;
            if (table.held.capacity == 0) try table.held.ensureTotalCapacityPrecise(allocator, held_rows);
            if (space > 0 and table.copied.buffer.len == 0) table.copied = .init(try allocator.alloc(u8, copied_bytes));
        }

        fn writeHeld(table: *Self) writer_mod.RecordWriteError!void {
            const rows = table.held.items;
            if (rows.len > 0) try table.write(rows.len, .ofRows(rows, &table.scratch, table.rowBytes()));
            table.held.clearRetainingCapacity();
            table.copied.reset();
        }

        fn write(table: *Self, count: usize, source: Source(Row)) writer_mod.RecordWriteError!void {
            if (table.writer.groups.state != .open) return error.InvalidState;
            try table.writer.groups.fill(count, source);
        }

        fn rowBytes(table: *const Self) usize {
            return table.writer.shredder.records.flat_row_bytes;
        }
    };
}

// --- Matching ---

pub const TableReadError = records.Error || error{ NoSuchColumn, TypeMismatch, UnexpectedNull, UnknownName };

const MatchError = error{ NoSuchColumn, TypeMismatch };

fn leafCount(node: *const arrow.Schema) usize {
    if (node.n_children == 0) return 1;
    var count: usize = 0;
    for (node.children.?[0..@intCast(node.n_children)]) |child| count += leafCount(child);
    return count;
}

fn hasName(node: *const arrow.Schema, name: []const u8) bool {
    const given = node.name.?;
    return for (name, 0..) |character, i| {
        if (given[i] != character) break false;
    } else given[name.len] == 0;
}

fn isOneOf(format: []const u8, comptime formats: []const []const u8) bool {
    return for (formats) |each| {
        if (std.mem.eql(u8, format, each)) break true;
    } else false;
}

fn storedFormat(format: []const u8) u8 {
    if (isOneOf(format, &.{ "tdD", "tts", "ttm" })) return 'i';
    return if (format[0] == 't') 'l' else format[0];
}

fn Number(comptime format: u8) type {
    return switch (format) {
        'c' => i8,
        'C' => u8,
        's' => i16,
        'S' => u16,
        'i' => i32,
        'I' => u32,
        'l' => i64,
        'L' => u64,
        'f' => f32,
        'g' => f64,
        else => unreachable,
    };
}

fn holds(comptime Wide: type, comptime Narrow: type) bool {
    const floats = @as(u2, @intFromBool(@typeInfo(Wide) == .float)) + @intFromBool(@typeInfo(Narrow) == .float);
    if (floats > 0) return floats == 2 and @bitSizeOf(Wide) >= @bitSizeOf(Narrow);
    return std.math.minInt(Wide) <= std.math.minInt(Narrow) and std.math.maxInt(Wide) >= std.math.maxInt(Narrow);
}

// --- Reading ---

const FillError = error{ OutOfMemory, UnexpectedNull, UnknownName };

fn Slots(comptime T: type) type {
    return struct {
        first: [*]u8,
        step: usize = @sizeOf(T),

        inline fn at(slots: @This(), i: usize) *T {
            return @ptrCast(@alignCast(slots.first + i * slots.step));
        }

        fn inside(slots: @This(), comptime name: []const u8) Slots(@FieldType(T, name)) {
            return .{ .first = slots.first + @offsetOf(T, name), .step = slots.step };
        }
    };
}

fn Fixed(comptime From: type, comptime Value: type) type {
    return struct {
        values: [*]align(1) const From,

        inline fn at(fixed: @This(), i: usize) FillError!Value {
            return fixed.values[i];
        }
    };
}

const Booleans = struct {
    bitmap: [*]const u8,

    inline fn at(booleans: Booleans, i: usize) FillError!bool {
        return isSet(booleans.bitmap, i);
    }
};

fn Texts(comptime Value: type) type {
    return struct {
        ends: [*]align(1) const i32,
        bytes: [*]const u8,

        fn of(array: *const arrow.Array) @This() {
            return .{ .ends = @ptrCast(array.buffers.?[1].?), .bytes = @ptrCast(array.buffers.?[2].?) };
        }

        inline fn at(texts: @This(), i: usize) FillError!Value {
            const text = texts.bytes[@intCast(texts.ends[i])..@intCast(texts.ends[i + 1])];
            if (Value == Binary) return .{ .bytes = text };
            return if (Value == []const u8) text else std.meta.stringToEnum(Value, text) orelse error.UnknownName;
        }
    };
}

fn Names(comptime E: type) type {
    return struct {
        codes: [*]align(1) const u32,
        names: []const ?E,

        inline fn at(names: @This(), i: usize) FillError!E {
            return names.names[names.codes[i]] orelse error.UnknownName;
        }
    };
}

fn Lists(comptime List: type) type {
    return struct {
        ends: [*]align(1) const i32,
        first: usize,
        items: []const Item(List),

        inline fn at(lists: @This(), i: usize) FillError!List {
            const start = @as(usize, @intCast(lists.ends[i])) - lists.first;
            const items = lists.items[start .. @as(usize, @intCast(lists.ends[i + 1])) - lists.first];
            return if (List == ByteList) .{ .items = items } else items;
        }
    };
}

inline fn isSet(bitmap: [*]const u8, i: usize) bool {
    return bitmap[i / 8] >> @intCast(i % 8) & 1 != 0;
}

fn Column(comptime T: type) type {
    @setEvalBranchQuota(quota);
    const Value = Present(T);
    const kind = kindOf(Value);
    return struct {
        const Self = @This();
        const named = @typeInfo(Value) == .@"enum";
        const Below = switch (kind) {
            .list => Column(Item(Value)),
            .group => ForEachField(Value, Column),
            else => void,
        };

        format: u8 = 0,
        below: Below = undefined,
        names: if (named) []const ?Value else void = undefined,
        places: [if (kind == .group) childCount(Value) else 0]?usize = undefined,

        fn match(column: *Self, node: *const arrow.Schema, leaf: usize, leaves: *std.ArrayList(usize)) MatchError!void {
            @setEvalBranchQuota(quota);
            const format = std.mem.span(node.format.?);
            column.format = storedFormat(format);
            if (T != Value and column.format == 'n') return leaves.appendAssumeCapacity(leaf);
            const fits = switch (kind) {
                .boolean => isOneOf(format, &.{"b"}),
                .bytes => isOneOf(if (node.dictionary) |dictionary| std.mem.span(dictionary.format.?) else format, &.{ "u", "z" }),
                .fixed => if (@typeInfo(Value) == .array) isOneOf(format, &.{formatOf(Value)}) else switch (column.format) {
                    inline 'c', 'C', 's', 'S', 'i', 'I', 'l', 'L', 'f', 'g' => |each| comptime holds(Value, Number(each)),
                    else => false,
                },
                .list => isOneOf(format, &.{ "+l", "+m" }),
                .group => isOneOf(format, &.{"+s"}),
            };
            if (!fits) return error.TypeMismatch;
            switch (kind) {
                .list => try column.below.match(node.children.?[0], leaf, leaves),
                .group => try column.matchFields(node, leaf, leaves, null),
                else => leaves.appendAssumeCapacity(leaf),
            }
        }

        fn matchFields(column: *Self, node: *const arrow.Schema, first: usize, leaves: *std.ArrayList(usize), misfit: ?*[]const u8) MatchError!void {
            @setEvalBranchQuota(quota);
            const before = leaves.items.len;
            inline for (comptime namesOf(Value), &column.below, &column.places) |name, *below, *place| {
                errdefer if (misfit) |field| {
                    field.* = name;
                };
                place.* = null;
                var leaf = first;
                for (node.children.?[0..@intCast(node.n_children)], 0..) |child, i| {
                    if (hasName(child, name)) {
                        place.* = i;
                        try below.match(child, leaf, leaves);
                        break;
                    }
                    leaf += leafCount(child);
                } else if (comptime compat.defaultOf(Value, name) == null) return error.NoSuchColumn;
            }
            if (leaves.items.len == before and node.n_children > 0) leaves.appendAssumeCapacity(first);
        }

        fn fill(column: *const Self, arena: std.mem.Allocator, array: *const arrow.Array, from: usize, len: usize, out: Slots(T)) FillError!void {
            @setEvalBranchQuota(quota);
            if (T != Value and array.null_count == array.length) {
                for (0..len) |i| out.at(i).* = null;
                return;
            }
            const marks = marksOf(array);
            if (T == Value) try expectNoNulls(marks, from, len);
            const buffers = array.buffers.?;
            switch (kind) {
                .boolean => try put(Booleans{ .bitmap = @ptrCast(buffers[1].?) }, marks, from, len, out),
                .fixed => if (@typeInfo(Value) == .array) {
                    try put(Fixed(Value, Value){ .values = @ptrCast(buffers[1].?) }, marks, from, len, out);
                } else switch (column.format) {
                    inline 'c', 'C', 's', 'S', 'i', 'I', 'l', 'L', 'f', 'g' => |format| if (comptime holds(Value, Number(format))) {
                        try put(Fixed(Number(format), Value){ .values = @ptrCast(buffers[1].?) }, marks, from, len, out);
                    } else unreachable,
                    else => unreachable,
                },
                .bytes => {
                    if (named and array.dictionary != null) return put(Names(Value){ .codes = @ptrCast(buffers[1].?), .names = column.names }, marks, from, len, out);
                    try put(Texts(Value).of(array), marks, from, len, out);
                },
                .list => {
                    const ends: [*]align(1) const i32 = @ptrCast(buffers[1].?);
                    const first: usize = @intCast(ends[from]);
                    const items = try column.below.slice(arena, array.children.?[0], first, @as(usize, @intCast(ends[from + len])) - first);
                    try put(Lists(Value){ .ends = ends, .first = first, .items = items }, marks, from, len, out);
                },
                .group => if (T == Value) try column.fillFields(arena, array, from, len, out) else try column.fillPresent(arena, array, from, len, out),
            }
        }

        fn learnNames(column: *Self, arena: std.mem.Allocator, dictionary: *const arrow.Array) error{OutOfMemory}!void {
            const names = try arena.alloc(?Value, @intCast(dictionary.length));
            const texts: Texts([]const u8) = .of(dictionary);
            for (names, 0..) |*name, i| name.* = std.meta.stringToEnum(Value, texts.at(i) catch unreachable);
            column.names = names;
        }

        fn put(source: anytype, marks: ?[*]const u8, from: usize, len: usize, out: Slots(T)) FillError!void {
            if (T != Value) if (marks) |bitmap| {
                for (0..len) |i| {
                    const slot = out.at(i);
                    if (named) {
                        slot.* = if (isSet(bitmap, from + i)) try source.at(from + i) else null;
                    } else {
                        slot.* = try source.at(from + i);
                        if (!isSet(bitmap, from + i)) slot.* = null;
                    }
                }
                return;
            };
            for (0..len) |i| out.at(i).* = try source.at(from + i);
        }

        fn fillPresent(column: *const Self, arena: std.mem.Allocator, array: *const arrow.Array, from: usize, len: usize, out: Slots(T)) FillError!void {
            const marks = marksOf(array);
            var at: usize = 0;
            while (at < len) {
                const present = marks == null or isSet(marks.?, from + at);
                var end = at + 1;
                while (end < len and (marks == null or isSet(marks.?, from + end)) == present) end += 1;
                for (at..end) |i| out.at(i).* = if (present) @as(Value, undefined) else null;
                if (present) try column.fillFields(arena, array, from + at, end - at, .{ .first = @ptrCast(&out.at(at).*.?), .step = out.step });
                at = end;
            }
        }

        fn fillFields(column: *const Self, arena: std.mem.Allocator, array: *const arrow.Array, from: usize, len: usize, out: Slots(Value)) FillError!void {
            @setEvalBranchQuota(quota);
            inline for (comptime namesOf(Value), &column.below, column.places) |name, *below, place| {
                try fillField(name, below, place, arena, array, from, len, out.inside(name));
            }
        }

        fn fillField(comptime name: []const u8, below: anytype, place: ?usize, arena: std.mem.Allocator, array: *const arrow.Array, from: usize, len: usize, out: Slots(@FieldType(Value, name))) FillError!void {
            if (place) |index| return below.fill(arena, array.children.?[index], from, len, out);
            if (comptime compat.defaultOf(Value, name)) |value| {
                for (0..len) |i| out.at(i).* = value;
            } else unreachable;
        }

        fn slice(column: *const Self, arena: std.mem.Allocator, array: *const arrow.Array, from: usize, len: usize) FillError![]const T {
            if (comptime isPlain(T)) if (column.format == formatOf(T)[0]) {
                try expectNoNulls(marksOf(array), from, len);
                return @as([*]const T, @ptrCast(@alignCast(array.buffers.?[1].?)))[from..][0..len];
            };
            const made = try arena.alloc(T, len);
            try column.fill(arena, array, from, len, .{ .first = @ptrCast(made.ptr) });
            return made;
        }
    };
}

fn marksOf(array: *const arrow.Array) ?[*]const u8 {
    return if (array.null_count == 0) null else @ptrCast(array.buffers.?[0]);
}

fn expectNoNulls(marks: ?[*]const u8, from: usize, len: usize) error{UnexpectedNull}!void {
    const bitmap = marks orelse return;
    if (bits.count(bitmap[0 .. (from + len + 7) / 8], from, len) < len) return error.UnexpectedNull;
}

pub const TableReaderOptions = struct {
    row_groups: ?[]const usize = null,
    rows: ?[]const records.RowRange = null,
    gather: bool = false,
    filter: []const records.Term = &.{},
    max_rows: usize = 65_536,
    max_output_bytes: usize = 8 * 1024 * 1024,
    max_stored_page_bytes: usize = 64 * 1024 * 1024,
    max_header_bytes: usize = 16 * 1024 * 1024,
    max_decode_bytes: ?usize = null,
    misfit: ?*[]const u8 = null,
};

pub fn TableReader(comptime Row: type) type {
    comptime checkRow(Row);
    const names = namesOf(Row);
    return struct {
        const Self = @This();
        const read_rows = rowsWithin(Row, 256);
        const first_rows = 1024 * 1024 / @max(1, @sizeOf(Row));

        stream: records.RecordBatchReader,
        columns: Column(Row),
        arena: std.heap.ArenaAllocator,
        batch_arena: std.heap.ArenaAllocator,
        rows: []Row = &.{},
        batch: ?arrow.Array = null,
        at: usize = 0,
        misfit: ?*[]const u8,

        pub fn init(allocator: std.mem.Allocator, reader: *const reader_mod.Reader, options: TableReaderOptions) TableReadError!Self {
            @setEvalBranchQuota(quota);
            var leaves: std.ArrayList(usize) = try .initCapacity(allocator, reader.metadata.columns.len);
            defer leaves.deinit(allocator);
            var columns: Column(Row) = .{};
            var schema = try records.schemaOf(allocator, reader);
            defer arrow.release(&schema);
            try columns.matchFields(&schema, 0, &leaves, options.misfit);

            var enums: [names.len]usize = undefined;
            var enum_count: usize = 0;
            inline for (columns.below, columns.places) |below, place| if (@TypeOf(below).named) if (place) |field| if (below.format != 'n') {
                enums[enum_count] = field;
                enum_count += 1;
            };
            var asked: records.RecordBatchReaderOptions = .{ .columns = leaves.items, .dictionary_fields = enums[0..enum_count] };
            inline for (comptime namesOf(TableReaderOptions)) |name| if (comptime !std.mem.eql(u8, name, "misfit")) {
                @field(asked, name) = @field(options, name);
            };
            var stream: records.RecordBatchReader = try .init(allocator, reader, asked);
            errdefer stream.deinit();
            var kept = try stream.arrowSchema();
            defer arrow.release(&kept);
            leaves.clearRetainingCapacity();
            try columns.matchFields(&kept, 0, &leaves, options.misfit);
            return .{ .stream = stream, .columns = columns, .arena = .init(allocator), .batch_arena = .init(allocator), .misfit = options.misfit };
        }

        pub fn deinit(table: *Self) void {
            table.drop();
            table.stream.allocator.free(table.rows);
            table.arena.deinit();
            table.batch_arena.deinit();
            table.stream.deinit();
            table.* = undefined;
        }

        pub fn next(table: *Self) TableReadError!?[]const Row {
            @setEvalBranchQuota(quota);
            const len = try table.advance() orelse return null;
            if (table.rows.len == 0) table.rows = try table.stream.allocator.alloc(Row, read_rows);
            const rows = table.rows[0..len];
            const slots: Slots(Row) = .{ .first = @ptrCast(rows.ptr) };
            inline for (names, &table.columns.below, table.columns.places) |name, *below, place| {
                errdefer table.blame(name);
                try Column(Row).fillField(name, below, place, table.arena.allocator(), &table.batch.?, table.at, len, slots.inside(name));
            }
            table.at += len;
            return rows;
        }

        pub fn nextColumns(table: *Self) TableReadError!?Columns(Row) {
            @setEvalBranchQuota(quota);
            const len = try table.advance() orelse return null;
            const arena = table.arena.allocator();
            var columns: Columns(Row) = undefined;
            inline for (names, &table.columns.below, table.columns.places) |name, *below, place| {
                errdefer table.blame(name);
                @field(columns, name) = if (place) |index| try below.slice(arena, table.batch.?.children.?[index], table.at, len) else blk: {
                    const made = try arena.alloc(@FieldType(Row, name), len);
                    if (comptime compat.defaultOf(Row, name)) |value| @memset(made, value) else unreachable;
                    break :blk made;
                };
            }
            table.at += len;
            return columns;
        }

        pub fn readAll(table: *Self, arena: std.mem.Allocator) TableReadError![]Row {
            var most: usize = 0;
            for (table.stream.selection.items) |range| most +|= std.math.lossyCast(usize, range.end - range.start);
            var rows: std.ArrayList(Row) = .empty;
            while (try table.next()) |block| {
                const count = rows.items.len + block.len;
                if (count > rows.capacity) try rows.ensureTotalCapacityPrecise(arena, @max(count, @min(most, @max(8 * rows.capacity, first_rows))));
                var space: usize = 0;
                for (block) |*row| space += spaceOf(Row, row);
                var room: std.heap.FixedBufferAllocator = .init(try arena.alloc(u8, space));
                for (rows.addManyAsSliceAssumeCapacity(block.len), block) |*kept, row| {
                    kept.* = row;
                    moveInto(Row, kept, &room);
                }
            }
            return rows.items;
        }

        pub fn selectRows(table: *Self, rows: []const records.RowRange) TableReadError!void {
            table.drop();
            try table.stream.selectRows(rows);
        }

        pub fn rewind(table: *Self) void {
            table.drop();
            table.stream.rewind();
        }

        fn blame(table: *const Self, name: []const u8) void {
            if (table.misfit) |field| field.* = name;
        }

        fn drop(table: *Self) void {
            if (table.batch) |*batch| arrow.release(batch);
            table.batch = null;
            table.at = 0;
        }

        fn advance(table: *Self) TableReadError!?usize {
            @setEvalBranchQuota(quota);
            if (table.batch) |batch| if (table.at == batch.length) table.drop();
            if (table.batch == null) {
                table.batch = try table.stream.nextArray() orelse return null;
                errdefer {
                    table.drop();
                    table.stream.failed = true;
                }
                _ = table.batch_arena.reset(.retain_capacity);
                inline for (&table.columns.below, table.columns.places) |*below, place| if (@TypeOf(below.*).named) if (place) |index| {
                    if (table.batch.?.children.?[index].dictionary) |dictionary| try below.learnNames(table.batch_arena.allocator(), dictionary);
                };
            }
            _ = table.arena.reset(.retain_capacity);
            return @min(read_rows, @as(usize, @intCast(table.batch.?.length)) - table.at);
        }
    };
}
