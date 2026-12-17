//! Random Arrow data for checks of the writers: schemas with every type that `RecordWriter` takes,
//! nested a few levels deep, and arrays for them that begin at an offset, have nulls, and have
//! empty lists.
//!
//! A maker with `breaks` makes some arrays that a writer has to refuse: a null where none may be,
//! text that is not UTF-8, or offsets that go back. With `repeats` the values repeat, so a
//! dictionary stays small. Its arena holds everything that it makes.

const std = @import("std");
const Arrow = @import("zparq").arrow;

const leaf_formats = [_][*:0]const u8{
    "b",              "c",   "C",   "s",   "S", "i", "I", "l", "L",  "e",  "f",    "g",
    "tdD",            "ttm", "ttu", "ttn", "u", "U", "z", "Z", "vu", "vz", "tsm:", "tsu:UTC",
    "tsn:Asia/Tokyo",
};

const view_data = "the bytes that view arrays share, longer than a view holds by itself";

pub const Maker = struct {
    arena: std.mem.Allocator,
    random: std.Random,
    longest_list: usize = 3,
    longest_text: usize = 14,
    breaks: bool = false,
    repeats: bool = false,

    pub fn table(maker: Maker, depth: usize, arrays: []*Arrow.Array, most_rows: usize) !Arrow.Schema {
        const random = maker.random;
        const fields = try maker.arena.alloc(*Arrow.Schema, random.intRangeAtMost(usize, 1, 3));
        for (fields, 0..) |*field, i| field.* = try maker.schema(([_][*:0]const u8{ "x", "y", "z" })[i], depth);
        for (arrays) |*array_of| {
            const rows = random.uintAtMost(usize, most_rows);
            const children = try maker.arena.alloc(*Arrow.Array, fields.len);
            for (children, fields) |*child, field| child.* = try maker.array(field, rows);
            array_of.* = try maker.copy(Arrow.Array{ .length = @intCast(rows), .n_buffers = 1, .buffers = &.{null}, .n_children = @intCast(children.len), .children = children.ptr });
        }
        return .{ .format = "+s", .name = "", .n_children = @intCast(fields.len), .children = fields.ptr };
    }

    fn copy(maker: Maker, value: anytype) !*@TypeOf(value) {
        const place = try maker.arena.create(@TypeOf(value));
        place.* = value;
        return place;
    }

    fn schema(maker: Maker, name: [*:0]const u8, depth: usize) !*Arrow.Schema {
        const random = maker.random;
        const flags: i64 = if (random.boolean()) 2 else 0;
        if (depth == 0 or random.uintLessThan(u8, 5) < 2) return maker.copy(Arrow.Schema{ .name = name, .flags = flags, .format = try maker.leafFormat() });
        const kind = random.uintLessThan(u8, 4);
        const children = try maker.arena.alloc(*Arrow.Schema, if (kind == 0) random.intRangeAtMost(usize, 1, 3) else 1);
        if (kind == 3) {
            const parts = try maker.arena.alloc(*Arrow.Schema, 2);
            for (parts, [_][*:0]const u8{ "key", "value" }) |*part, part_name| part.* = try maker.schema(part_name, depth - 1);
            parts[0].flags = 0;
            children[0] = try maker.copy(Arrow.Schema{ .format = "+s", .name = "entries", .n_children = 2, .children = parts.ptr });
        } else for (children, 0..) |*child, i| child.* = try maker.schema(([_][*:0]const u8{ "a", "b", "c" })[i], depth - 1);
        return maker.copy(Arrow.Schema{ .name = name, .flags = flags, .format = ([_][*:0]const u8{ "+s", "+l", "+L", "+m" })[kind], .n_children = @intCast(children.len), .children = children.ptr });
    }

    fn leafFormat(maker: Maker) ![*:0]const u8 {
        const random = maker.random;
        if (maker.longest_text > 100 and random.boolean()) return ([_][*:0]const u8{ "u", "U", "z", "Z" })[random.uintLessThan(usize, 4)];
        const kind = random.uintLessThan(usize, leaf_formats.len + 3);
        if (kind < leaf_formats.len) return leaf_formats[kind];
        if (kind == leaf_formats.len) return (try std.fmt.allocPrintSentinel(maker.arena, "w:{d}", .{random.intRangeAtMost(usize, 1, 20)}, 0)).ptr;
        const precision = random.intRangeAtMost(usize, 1, 38);
        return (try std.fmt.allocPrintSentinel(maker.arena, "d:{d},{d}", .{ precision, random.uintAtMost(usize, precision) }, 0)).ptr;
    }

    fn array(maker: Maker, form: *const Arrow.Schema, length: usize) !*Arrow.Array {
        const random = maker.random;
        const arena = maker.arena;
        const offset = if (random.boolean()) random.uintAtMost(usize, 9) else 0;
        const count = offset + length;
        const format = std.mem.span(form.format.?);
        const broken = maker.breaks and random.uintLessThan(u8, 6) == 0;
        var validity: ?*const anyopaque = null;
        var nulls: i64 = 0;
        if ((form.flags & 2 != 0 or broken) and random.uintLessThan(u8, 3) != 0) {
            const bitmap = try arena.alloc(u8, count / 8 + 1);
            const density = random.uintAtMost(u8, 9);
            for (bitmap) |*byte| {
                byte.* = 0;
                for (0..8) |bit| byte.* |= @as(u8, @intFromBool(random.uintLessThan(u8, 10) >= density)) << @intCast(bit);
            }
            for (offset..count) |i| nulls += @intFromBool(bitmap[i / 8] >> @intCast(i % 8) & 1 == 0);
            if (random.uintLessThan(u8, 4) == 0) nulls = -1;
            validity = bitmap.ptr;
        }
        var buffers: std.ArrayList(?*const anyopaque) = .empty;
        try buffers.append(arena, validity);
        var children: []*Arrow.Array = &.{};
        if (std.mem.eql(u8, format, "+s")) {
            children = try arena.alloc(*Arrow.Array, @intCast(form.n_children));
            for (children, form.children.?) |*child, child_form| child.* = try maker.array(child_form, count);
        } else if (format[0] == '+' or std.mem.eql(u8, format, "u") or std.mem.eql(u8, format, "U") or std.mem.eql(u8, format, "z") or std.mem.eql(u8, format, "Z")) {
            const lists = format[0] == '+';
            const wide = if (lists) format[1] == 'L' else format[0] < 'a';
            const width: usize = if (wide) 8 else 4;
            const offsets = try arena.alloc(u8, (count + 1) * width);
            var data: std.ArrayList(u8) = .empty;
            var end: usize = random.uintAtMost(usize, 5);
            var last = end;
            if (!lists) try data.appendNTimes(arena, '.', end);
            for (0..count + 1) |i| {
                if (i > 0 and random.uintLessThan(u8, 4) != 0) {
                    if (lists) end += random.uintAtMost(usize, maker.longest_list) else {
                        try maker.appendText(&data, last, format[0] == 'z' or format[0] == 'Z');
                        last = end;
                        end = data.items.len;
                    }
                }
                const written = if (broken and random.uintLessThan(usize, count + 1) == 0) end / 2 else end;
                if (wide) std.mem.writeInt(i64, offsets[i * 8 ..][0..8], @intCast(written), .little) else std.mem.writeInt(i32, offsets[i * 4 ..][0..4], @intCast(written), .little);
            }
            try buffers.append(arena, offsets.ptr);
            if (lists) {
                children = try arena.alloc(*Arrow.Array, 1);
                children[0] = try maker.array(form.children.?[0], end);
            } else {
                try data.append(arena, '.');
                if (broken) data.items[random.uintLessThan(usize, data.items.len)] = 0xff;
                try buffers.append(arena, data.items.ptr);
            }
        } else if (format[0] == 'v') {
            const views = try arena.alloc(u8, count * 16);
            for (0..count) |i| {
                const view = views[i * 16 ..][0..16];
                @memset(view, 0);
                const size = random.uintAtMost(usize, 20);
                const at = random.uintAtMost(usize, if (maker.repeats) 1 else view_data.len - size);
                std.mem.writeInt(i32, view[0..4], @intCast(size), .little);
                if (size <= 12) @memcpy(view[4..][0..size], view_data[at..][0..size]) else {
                    @memcpy(view[4..8], view_data[at..][0..4]);
                    std.mem.writeInt(i32, view[12..16], @intCast(at), .little);
                }
            }
            const sizes = try arena.dupe(i64, &.{view_data.len});
            try buffers.appendSlice(arena, &.{ views.ptr, view_data.ptr, sizes.ptr });
        } else try buffers.append(arena, (try maker.fixedValues(format, count)).ptr);
        return maker.copy(Arrow.Array{ .length = @intCast(length), .offset = @intCast(offset), .null_count = nulls, .n_buffers = @intCast(buffers.items.len), .buffers = buffers.items.ptr, .n_children = @intCast(children.len), .children = if (children.len > 0) children.ptr else null });
    }

    fn appendText(maker: Maker, data: *std.ArrayList(u8), last: usize, binary: bool) !void {
        const random = maker.random;
        const length = random.uintAtMost(usize, maker.longest_text);
        if (maker.repeats) return data.appendNTimes(maker.arena, 'a', length);
        const before = data.items.len;
        if (length > 64 and length < before and random.boolean()) return maker.appendPart(data, random.uintLessThan(usize, before - length), length);
        if (random.uintLessThan(u8, 4) == 0) try maker.appendPart(data, last, @min(before - last, 4 * (maker.longest_text - length)));
        const wide = random.uintLessThan(u8, 8) == 0;
        for (0..length) |_| {
            if (binary) {
                try data.append(maker.arena, if (random.uintLessThan(u8, 4) == 0) ([_]u8{ 0, 0xff })[random.uintLessThan(usize, 2)] else random.int(u8));
            } else if (wide and random.boolean()) {
                try data.appendSlice(maker.arena, ([_][]const u8{ "é", "漢", "𝛼" })[random.uintLessThan(usize, 3)]);
            } else try data.append(maker.arena, random.intRangeAtMost(u8, ' ', '~'));
        }
    }

    fn appendPart(maker: Maker, data: *std.ArrayList(u8), start: usize, length: usize) !void {
        var from = start;
        var to = start + length;
        while (from < to and data.items[from] & 0xc0 == 0x80) from += 1;
        while (to > from and to < data.items.len and data.items[to] & 0xc0 == 0x80) to -= 1;
        try data.ensureUnusedCapacity(maker.arena, to - from);
        data.appendSliceAssumeCapacity(data.items[from..to]);
    }

    fn fixedValues(maker: Maker, format: []const u8, count: usize) ![]align(16) u8 {
        const random = maker.random;
        const width = widthOf(format);
        const values = try maker.arena.alignedAlloc(u8, .@"16", count * width + 1);
        if (std.mem.eql(u8, format, "b")) {
            random.bytes(values);
            return values;
        }
        var pool: [8][20]u8 = undefined;
        for (&pool) |*value| maker.fixedValue(format, value[0..width]);
        const few = random.intRangeAtMost(usize, 1, pool.len);
        for (0..count) |i| {
            const value = values[i * width ..][0..width];
            if (maker.repeats) @memcpy(value, pool[random.uintLessThan(usize, few)][0..width]) else maker.fixedValue(format, value);
        }
        return values;
    }

    fn fixedValue(maker: Maker, format: []const u8, value: []u8) void {
        const random = maker.random;
        random.bytes(value);
        if (std.mem.startsWith(u8, format, "d:")) {
            const comma = std.mem.indexOfScalar(u8, format, ',').?;
            const precision = std.fmt.parseInt(u8, format[2..comma], 10) catch unreachable;
            const bound = std.math.powi(u128, 10, precision) catch unreachable;
            const magnitude: i128 = @intCast(random.int(u128) % bound);
            return std.mem.writeInt(i128, value[0..16], if (random.boolean()) magnitude else -magnitude, .little);
        }
        if (format.len != 1 or random.uintLessThan(u8, 3) != 0) return;
        switch (format[0]) {
            'e' => std.mem.writeInt(u16, value[0..2], ([_]u16{ 0, 0x8000, 0x7c00, 0xfc00, 0x7e00, 0xfe01, 1, 0x3c00 })[random.uintLessThan(usize, 8)], .little),
            'f' => std.mem.writeInt(u32, value[0..4], ([_]u32{ 0, 0x8000_0000, 0x7f80_0000, 0xff80_0000, 0x7fc0_0000, 0xffc0_0001, 1, 0x3f80_0000 })[random.uintLessThan(usize, 8)], .little),
            'g' => std.mem.writeInt(u64, value[0..8], ([_]u64{ 0, 1 << 63, 0x7ff0 << 48, 0xfff0 << 48, 0x7ff8 << 48, 0xfff8 << 48 | 1, 1, 0x3ff0 << 48 })[random.uintLessThan(usize, 8)], .little),
            else => {},
        }
    }
};

fn widthOf(format: []const u8) usize {
    if (std.mem.startsWith(u8, format, "w:")) return std.fmt.parseInt(usize, format[2..], 10) catch unreachable;
    if (std.mem.startsWith(u8, format, "d:")) return 16;
    if (std.mem.eql(u8, format, "tdD") or std.mem.eql(u8, format, "ttm")) return 4;
    if (format.len > 1) return 8;
    return switch (format[0]) {
        'b', 'c', 'C' => 1,
        's', 'S', 'e' => 2,
        'i', 'I', 'f' => 4,
        else => 8,
    };
}
