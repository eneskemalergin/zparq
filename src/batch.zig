//! The decoded values of one leaf column chunk.
//!
//! A `ColumnChunk` owns its buffers and keeps their capacity when it is decoded
//! into again, so a caller that reads many chunks into one batch allocates
//! only when a chunk is larger than any before it.

const std = @import("std");

const bits = @import("bits.zig");
const metadata = @import("metadata.zig");

const PhysicalType = metadata.PhysicalType;

pub const Layout = enum {
    /// One value slot per row of a flat column, or per list element of a
    /// repeated column. A null slot holds zero, an empty byte array, or zero
    /// bytes. This is the Arrow layout.
    spaced,
    /// One value slot per present value, in entry order.
    dense,
};

/// Decoded values of one leaf column for one row group.
///
/// A flat column has one level entry per row. With `.spaced`, value slot
/// `i` is row `i` and `isNull(i)` tells whether it holds a value. A repeated
/// column has one level entry per list element, empty list, or null list;
/// with `.spaced` it has one slot per element, null elements included, and
/// `listView` gives each row's range of slots. `definitionLevels` and
/// `repetitionLevels` return the levels for callers that rebuild deeper
/// nesting themselves. Booleans are stored as an LSB-first bitmap. Byte
/// arrays are stored as `valueCount() + 1` offsets into one byte buffer.
///
/// `nullCount`, `valueCount`, and `rowCount` give the counts, and `values`, `byteArray`,
/// `boolean`, and `isNull` the slots. The fields after `len` are how the batch stores them.
/// A caller sets them to fill a batch for a writer, and otherwise leaves them alone.
pub const ColumnChunk = struct {
    physical_type: PhysicalType = .boolean,
    /// Byte width of FIXED_LEN_BYTE_ARRAY values, otherwise 0.
    type_length: u32 = 0,
    max_definition_level: u16 = 0,
    max_repetition_level: u16 = 0,
    element_definition_level: u16 = 0,
    layout: Layout = .spaced,
    /// A BYTE_ARRAY batch in dictionary form. `value_bytes` holds one u32 index
    /// per value slot into the dictionary, and `bytes` with `dict_offsets` hold
    /// the dictionary entries. `offsets` then holds the cumulative output charge
    /// of the slots, each slot's plain byte length plus its 4-byte index, so the
    /// cost of a span reads it as it reads plain offsets. See `dictionaryLen`.
    dictionary: bool = false,
    /// Level entries decoded. Equals the row count of a flat column.
    len: usize = 0,
    /// Level entries without a value: null rows of a flat column; null
    /// elements, empty lists, and null lists of a repeated column.
    null_entries: usize = 0,
    value_count: usize = 0,
    null_slots: usize = 0,
    row_count: usize = 0,

    validity_bits: std.ArrayList(u8) = .empty,
    value_bytes: std.array_list.Aligned(u8, .@"16") = .empty,
    offsets: std.ArrayList(u32) = .empty,
    bytes: std.ArrayList(u8) = .empty,
    /// Dictionary entry ends in `bytes`, with a leading 0, when `dictionary` is set.
    dict_offsets: std.ArrayList(u32) = .empty,
    def_levels: std.ArrayList(u16) = .empty,
    rep_levels: std.ArrayList(u16) = .empty,
    /// The fixed-width values when they are read in place from a decoded page
    /// instead of copied into `value_bytes`, which is then empty. Only a column
    /// cursor's batch borrows, and only until it reads its next page; `clear`
    /// drops the slice. `valueBytes` returns the values from either storage.
    borrowed_values: ?[]const u8 = null,

    pub fn deinit(batch: *ColumnChunk, allocator: std.mem.Allocator) void {
        batch.validity_bits.deinit(allocator);
        batch.value_bytes.deinit(allocator);
        batch.offsets.deinit(allocator);
        batch.bytes.deinit(allocator);
        batch.dict_offsets.deinit(allocator);
        batch.def_levels.deinit(allocator);
        batch.rep_levels.deinit(allocator);
        batch.* = undefined;
    }

    /// Empties the batch and keeps its buffers. The column fields are kept.
    pub fn clear(batch: *ColumnChunk) void {
        batch.len = 0;
        batch.null_entries = 0;
        batch.value_count = 0;
        batch.null_slots = 0;
        batch.row_count = 0;
        batch.borrowed_values = null;
        batch.validity_bits.clearRetainingCapacity();
        batch.value_bytes.clearRetainingCapacity();
        batch.offsets.clearRetainingCapacity();
        batch.bytes.clearRetainingCapacity();
        batch.dict_offsets.clearRetainingCapacity();
        batch.def_levels.clearRetainingCapacity();
        batch.rep_levels.clearRetainingCapacity();
    }

    /// The indices of a dictionary batch, one per value slot.
    pub fn dictionaryIndices(batch: *const ColumnChunk) []const u32 {
        std.debug.assert(batch.dictionary);
        return @as([*]const u32, @ptrCast(batch.value_bytes.items.ptr))[0 .. batch.value_bytes.items.len / 4];
    }

    /// Entries of the dictionary that the first `rows` slots reference: 0 when
    /// no slot among them holds a value. The window's dictionary takes entries
    /// in first-use order, so the entries those slots reference are the first
    /// ones, and the largest index among them, plus one, is their count. Null
    /// slots hold index 0, which never exceeds that largest index.
    pub fn dictionaryLen(batch: *const ColumnChunk, rows: usize) usize {
        std.debug.assert(batch.dictionary and rows <= batch.value_count);
        if (rows == 0) return 0;
        if (batch.null_slots != 0 and bits.count(batch.validity_bits.items, 0, rows) == 0) return 0;
        return largestIndex(batch.dictionaryIndices()[0..rows]) + 1;
    }

    /// The bytes of dictionary entry `index`.
    pub fn dictionaryEntry(batch: *const ColumnChunk, index: u32) []const u8 {
        std.debug.assert(batch.dictionary and index + 1 < batch.dict_offsets.items.len);
        return batch.bytes.items[batch.dict_offsets.items[index]..batch.dict_offsets.items[index + 1]];
    }

    /// Number of level entries without a value, as the format counts nulls: the null rows of a
    /// flat column, and the null elements, empty lists, and null lists of a repeated one.
    pub fn nullCount(batch: *const ColumnChunk) usize {
        return batch.null_entries;
    }

    /// Number of value slots.
    pub fn valueCount(batch: *const ColumnChunk) usize {
        return batch.value_count;
    }

    /// Number of rows: level entries that start a new record.
    pub fn rowCount(batch: *const ColumnChunk) usize {
        return batch.row_count;
    }

    /// The bytes of the fixed-width value slots, back to back: the batch's own
    /// buffer, or the page bytes a column cursor's batch borrows.
    pub fn valueBytes(batch: *const ColumnChunk) []const u8 {
        return batch.borrowed_values orelse batch.value_bytes.items;
    }

    /// Returns the fixed-width values as `T`. `T` may be the column's own
    /// type or an integer of the same width and opposite signedness:
    /// `i32` or `u32` for INT32, `i64` or `u64` for INT64, `f32` for FLOAT,
    /// `f64` for DOUBLE, and `[12]u8` for INT96. The slice may be unaligned.
    pub fn values(batch: *const ColumnChunk, comptime T: type) error{TypeMismatch}![]align(1) const T {
        const expected: PhysicalType = switch (T) {
            i32, u32 => .int32,
            i64, u64 => .int64,
            f32 => .float,
            f64 => .double,
            [12]u8 => .int96,
            else => @compileError("values() takes i32, u32, i64, u64, f32, f64, or [12]u8"),
        };
        if (batch.physical_type != expected) return error.TypeMismatch;
        const count = batch.value_count;
        const bytes = batch.valueBytes()[0 .. count * @sizeOf(T)];
        return @as([*]align(1) const T, @ptrCast(bytes.ptr))[0..count];
    }

    /// Returns whether value slot `i` is null. Always false for `.dense`.
    pub fn isNull(batch: *const ColumnChunk, i: usize) bool {
        std.debug.assert(i < batch.value_count);
        if (batch.null_slots == 0) return false;
        return !bits.get(batch.validity_bits.items, i);
    }

    /// LSB-first bitmap with bit `i` set when slot `i` holds a value, or
    /// null when no slot is null.
    pub fn validity(batch: *const ColumnChunk) ?[]const u8 {
        if (batch.null_slots == 0) return null;
        return batch.validity_bits.items;
    }

    /// Returns value slot `i` of a BOOLEAN batch.
    pub fn boolean(batch: *const ColumnChunk, i: usize) bool {
        std.debug.assert(batch.physical_type == .boolean and i < batch.value_count);
        return bits.get(batch.value_bytes.items, i);
    }

    /// Returns the LSB-first Boolean bitmap. Bit `i` corresponds to value slot
    /// `i`, including null slots in a `.spaced` batch, whose bits are zero.
    pub fn booleanBitmap(batch: *const ColumnChunk) []const u8 {
        std.debug.assert(batch.physical_type == .boolean);
        return batch.value_bytes.items;
    }

    /// Counts true bits in a BOOLEAN batch without visiting each slot. Null
    /// slots are zero, so they do not contribute. Bits outside `valueCount()`
    /// in the final byte are ignored.
    pub fn countTrue(batch: *const ColumnChunk) usize {
        const bytes = batch.booleanBitmap();
        std.debug.assert(bytes.len >= (batch.value_count + 7) / 8);
        const full = batch.value_count / 8;
        var total: usize = 0;
        for (bytes[0..full]) |byte| total += @popCount(byte);
        const remainder = batch.value_count % 8;
        if (remainder != 0) {
            const mask: u8 = (@as(u8, 1) << @intCast(remainder)) - 1;
            total += @popCount(bytes[full] & mask);
        }
        return total;
    }

    /// Returns value slot `i` of a BYTE_ARRAY or FIXED_LEN_BYTE_ARRAY batch.
    /// The slice borrows from the batch. A dictionary batch has no byte
    /// offsets of its own: use `dictionaryEntry` on its indices.
    pub fn byteArray(batch: *const ColumnChunk, i: usize) []const u8 {
        std.debug.assert(i < batch.value_count and !batch.dictionary);
        switch (batch.physical_type) {
            .byte_array => return batch.bytes.items[batch.offsets.items[i]..batch.offsets.items[i + 1]],
            .fixed_len_byte_array => {
                const width = batch.type_length;
                return batch.valueBytes()[i * width ..][0..width];
            },
            else => unreachable,
        }
    }

    /// Byte-array offsets, `valueCount() + 1` entries starting at 0.
    pub fn byteArrayOffsets(batch: *const ColumnChunk) []const u32 {
        return batch.offsets.items;
    }

    /// The bytes of every byte-array value, back to back.
    pub fn byteArrayData(batch: *const ColumnChunk) []const u8 {
        return batch.bytes.items;
    }

    /// Definition level of each entry, or null for a flat column whose
    /// maximum definition level is 0 or 1, where `isNull` carries the same
    /// facts.
    pub fn definitionLevels(batch: *const ColumnChunk) ?[]const u16 {
        if (batch.max_definition_level <= 1 and batch.max_repetition_level == 0) return null;
        return batch.def_levels.items;
    }

    /// Repetition level of each entry, or null for a flat column.
    pub fn repetitionLevels(batch: *const ColumnChunk) ?[]const u16 {
        if (batch.max_repetition_level == 0) return null;
        return batch.rep_levels.items;
    }

    /// Builds row offsets into this batch's value slots for a column with
    /// one level of repetition, such as `list<int32>`. Row `r` owns slots
    /// `offsets[r]..offsets[r + 1]`. The caller owns the result and frees it
    /// with `ListView.deinit`; the batch must outlive it.
    pub fn listView(batch: *const ColumnChunk, allocator: std.mem.Allocator) error{ NotRepeated, UnsupportedNesting, OutOfMemory }!ListView {
        if (batch.max_repetition_level == 0) return error.NotRepeated;
        if (batch.max_repetition_level > 1) return error.UnsupportedNesting;
        const rows = batch.row_count;
        const offsets = try allocator.alloc(u32, rows + 1);
        errdefer allocator.free(offsets);
        const row_bits = try allocator.alloc(u8, rows / 8 + 1);
        errdefer allocator.free(row_bits);
        bits.fillBytes(row_bits, 0);

        // A list is null when the entry stops above its repeated node; an
        // entry at the repeated node's level or deeper is an element slot.
        const element_def = batch.element_definition_level;
        const slot_def = if (batch.layout == .spaced) element_def else batch.max_definition_level;
        var row: usize = 0;
        var slot: u32 = 0;
        var null_rows: usize = 0;
        for (batch.rep_levels.items, batch.def_levels.items) |rep, def| {
            if (rep == 0) {
                offsets[row] = slot;
                const valid = def + 1 >= element_def;
                bits.set(row_bits, row, valid);
                null_rows += @intFromBool(!valid);
                row += 1;
            }
            if (def >= slot_def) slot += 1;
        }
        std.debug.assert(row == rows and slot == batch.value_count);
        offsets[rows] = slot;
        if (null_rows == 0) {
            allocator.free(row_bits);
            return .{ .offsets = offsets, .validity_bits = null };
        }
        return .{ .offsets = offsets, .validity_bits = row_bits };
    }
};

/// Dictionary offsets of a dictionary with one empty entry, which a dictionary
/// with no referenced entries presents so that index 0 stays in range.
pub const empty_dictionary_offsets = [2]u32{ 0, 0 };

/// Whether the levels of consecutive entries of a leaf describe lists. An entry at
/// repetition level `r` adds an element to a list of the path's `r`th repeated node,
/// so it and the entry before it both reach that node's definition level,
/// `lists[r - 1]`. `previous` is the definition level of the entry before the first,
/// or null when the first entry must start a record.
pub fn levelsFormLists(lists: []const u16, repetition: []const u16, definition: []const u16, previous: ?u16) bool {
    if (repetition.len == 0) return true;
    if (previous == null and repetition[0] != 0) return false;
    const width = 16;
    const Levels = @Vector(width, u16);
    for (lists, 1..) |element, depth| {
        const level: u16 = @intCast(depth);
        if (repetition[0] >= level and @min(previous orelse 0, definition[0]) < element) return false;
        // How far any adding entry, or the one before it, falls short of `element`.
        var short: Levels = @splat(0);
        var i: usize = 1;
        while (i + width <= repetition.len) : (i += width) {
            const adds = @as(Levels, repetition[i..][0..width].*) >= @as(Levels, @splat(level));
            const lower = @min(@as(Levels, definition[i - 1 ..][0..width].*), @as(Levels, definition[i..][0..width].*));
            short |= @select(u16, adds, @as(Levels, @splat(element)) -| lower, @as(Levels, @splat(0)));
        }
        if (@reduce(.Or, short) != 0) return false;
        while (i < repetition.len) : (i += 1) {
            if (repetition[i] >= level and @min(definition[i - 1], definition[i]) < element) return false;
        }
    }
    return true;
}

/// The entries of one nested leaf, as the record writer shreds them: the levels
/// of every entry, and the PLAIN bytes of the present values with no slot for a
/// null or an empty list. A byte array is its 4-byte little-endian length and its
/// bytes, as a PLAIN page stores it, so pages are made of these bytes without a
/// slot-by-slot pass. A BOOLEAN takes a byte.
pub const LeafEntries = struct {
    def_levels: std.ArrayList(u16) = .empty,
    /// Empty for a leaf without repetition.
    rep_levels: std.ArrayList(u16) = .empty,
    plain: std.ArrayList(u8) = .empty,
    /// Level entries.
    len: usize = 0,
    /// Entries that start a root record.
    row_count: usize = 0,
    /// Present values, the values in `plain`.
    values: usize = 0,
    /// Bytes of the byte-array values without their length prefixes, bounded as
    /// a byte-array batch bounds its byte buffer.
    value_bytes: usize = 0,

    pub fn deinit(entries: *LeafEntries, allocator: std.mem.Allocator) void {
        entries.def_levels.deinit(allocator);
        entries.rep_levels.deinit(allocator);
        entries.plain.deinit(allocator);
        entries.* = undefined;
    }

    /// Empties the entries and keeps the buffers' capacity.
    pub fn clear(entries: *LeafEntries) void {
        entries.def_levels.clearRetainingCapacity();
        entries.rep_levels.clearRetainingCapacity();
        entries.plain.clearRetainingCapacity();
        entries.len = 0;
        entries.row_count = 0;
        entries.values = 0;
        entries.value_bytes = 0;
    }

    pub fn rows(entries: *const LeafEntries) NestedRows {
        return .{ .definition = entries.def_levels.items, .repetition = entries.rep_levels.items, .rows = entries.row_count, .values = entries.values, .plain = entries.plain.items };
    }
};

/// Whole records of a nested leaf where they lie: the levels of each entry, and the PLAIN
/// bytes of the values that are not null. A BOOLEAN takes one byte here.
pub const NestedRows = struct {
    definition: []const u16,
    /// Empty for a leaf without repetition.
    repetition: []const u16,
    /// Entries that start a root record.
    rows: usize,
    values: usize,
    plain: []const u8,
};

/// Rows of a flat leaf where they lie, in a batch or in an Arrow array.
pub const FlatRows = struct {
    len: usize,
    nulls: usize = 0,
    /// Bit `validity_start + i` is set when row `i` has a value. Only read when there are nulls.
    validity: []const u8 = &.{},
    validity_start: usize = 0,
    values: union(enum) {
        /// A slot of the leaf's width for each row. That of a null holds anything.
        fixed: []const u8,
        /// Bit `start + i` is the value of row `i`.
        boolean: struct { bitmap: []const u8, start: usize },
        /// The value of row `i` is `data[offsets[i]..offsets[i + 1]]`. The offsets ascend.
        bytes: struct { offsets: []align(1) const u32, data: []const u8 },
    },

    /// Rows `offset..offset + len` of a spaced flat batch that is not in dictionary form.
    pub fn of(batch: *const ColumnChunk, offset: usize, len: usize) FlatRows {
        std.debug.assert(batch.layout == .spaced and !batch.dictionary and offset + len <= batch.value_count);
        return .{
            .len = len,
            .nulls = if (batch.validity()) |validity| len - bits.count(validity, offset, len) else 0,
            .validity = batch.validity_bits.items,
            .validity_start = offset,
            .values = switch (batch.physical_type) {
                .boolean => .{ .boolean = .{ .bitmap = batch.value_bytes.items, .start = offset } },
                .byte_array => .{ .bytes = .{ .offsets = if (len == 0) &.{0} else batch.offsets.items[offset..][0 .. len + 1], .data = batch.bytes.items } },
                else => |physical| blk: {
                    const width = physical.fixedWidth(batch.type_length).?;
                    break :blk .{ .fixed = batch.valueBytes()[offset * width ..][0 .. len * width] };
                },
            },
        };
    }

    /// Rows `from..from + len` of these, for a leaf with values of `width` bytes.
    pub fn part(rows: FlatRows, width: usize, from: usize, len: usize) FlatRows {
        if (len == rows.len) return rows;
        var result = rows;
        result.len = len;
        result.validity_start += from;
        if (rows.nulls > 0) result.nulls = len - bits.count(rows.validity, result.validity_start, len);
        switch (result.values) {
            .fixed => |*slots| slots.* = slots.*[from * width ..][0 .. len * width],
            .boolean => |*run| run.start += from,
            .bytes => |*run| run.offsets = run.offsets[from..][0 .. len + 1],
        }
        return result;
    }

    pub fn isNull(rows: FlatRows, i: usize) bool {
        return rows.nulls > 0 and !bits.get(rows.validity, rows.validity_start + i);
    }

    /// Bytes that the byte arrays of the `nulls` null rows among `from..from + len` cover,
    /// which are usually none.
    pub fn nullBytes(rows: FlatRows, from: usize, len: usize, nulls: usize) usize {
        if (nulls == 0) return 0;
        const offsets = rows.values.bytes.offsets[from..];
        var total: usize = 0;
        var at: usize = 0;
        while (at < len) : (at += 64) {
            var missing = ~bits.load64(rows.validity, rows.validity_start + from + at);
            if (len - at < 64) missing &= (@as(u64, 1) << @intCast(len - at)) - 1;
            while (missing != 0) : (missing &= missing - 1) {
                const row = at + @ctz(missing);
                total += offsets[row + 1] - offsets[row];
            }
        }
        return total;
    }

    /// What the rows count for against the limit of a row group: two bytes for a level, one
    /// for a validity, a slot for each value, and four bytes and its own for a byte array.
    pub fn logicalBytes(rows: FlatRows, nullable: bool) usize {
        return 3 * @as(usize, @intFromBool(nullable)) * rows.len + switch (rows.values) {
            .fixed => |slots| slots.len,
            .boolean => rows.len,
            .bytes => |run| 4 * rows.len + (run.offsets[rows.len] - run.offsets[0] - rows.nullBytes(0, rows.len, rows.nulls)),
        };
    }
};

/// Whether no offset is smaller than the one before it.
pub fn ascends(offsets: []align(1) const u32) bool {
    const Lanes = @Vector(16, u32);
    var falls: @Vector(16, bool) = @splat(false);
    var i: usize = 0;
    while (i + 17 <= offsets.len) : (i += 16) {
        const here = bits.loadAs(Lanes, @ptrCast(offsets[i..][0..16]));
        const next = bits.loadAs(Lanes, @ptrCast(offsets[i + 1 ..][0..16]));
        falls = @select(bool, next < here, @as(@Vector(16, bool), @splat(true)), falls);
    }
    if (@reduce(.Or, falls)) return false;
    while (i + 1 < offsets.len) : (i += 1) if (offsets[i + 1] < offsets[i]) return false;
    return true;
}

fn largestIndex(indices: []const u32) u32 {
    var largest: u32 = 0;
    for (indices) |index| largest = @max(largest, index);
    return largest;
}

/// Row offsets of a repeated column, built by `ColumnChunk.listView`.
pub const ListView = struct {
    /// `rows + 1` offsets into the batch's value slots.
    offsets: []u32,
    /// Bit `r` set when row `r` holds a list (possibly empty); null when no
    /// row's list is null.
    validity_bits: ?[]u8,

    pub fn deinit(view: *ListView, allocator: std.mem.Allocator) void {
        allocator.free(view.offsets);
        if (view.validity_bits) |row_bits| allocator.free(row_bits);
        view.* = undefined;
    }

    pub fn len(view: *const ListView) usize {
        return view.offsets.len - 1;
    }

    /// Returns whether row `row`'s list is null, as opposed to empty.
    pub fn isNull(view: *const ListView, row: usize) bool {
        const row_bits = view.validity_bits orelse return false;
        return !bits.get(row_bits, row);
    }

    /// Returns the range of value slots that row `row` owns.
    pub fn slots(view: *const ListView, row: usize) struct { start: usize, end: usize } {
        return .{ .start = view.offsets[row], .end = view.offsets[row + 1] };
    }
};

test "[edge] - [batch]: counts packed Boolean values with a tail" {
    var batch: ColumnChunk = .{ .physical_type = .boolean };
    defer batch.value_bytes.deinit(std.testing.allocator);
    try batch.value_bytes.appendSlice(std.testing.allocator, &.{ 0b0000_0101, 0b1111_1111 });
    batch.value_count = 10;
    try std.testing.expectEqual(@as(usize, 4), batch.countTrue());
    batch.value_count = 8;
    try std.testing.expectEqual(@as(usize, 2), batch.countTrue());
    batch.value_count = 0;
    try std.testing.expectEqual(@as(usize, 0), batch.countTrue());
}

test "[property] - [levels]: an entry short of its list is found at every position" {
    var repetition: [40]u16 = @splat(1);
    repetition[0] = 0;
    for (1..repetition.len + 1) |len| {
        var definition: [40]u16 = @splat(1);
        try std.testing.expect(levelsFormLists(&.{1}, repetition[0..len], definition[0..len], null));
        for (0..len) |at| {
            definition[at] = 0;
            defer definition[at] = 1;
            // A record of one entry may have no list; every other entry here adds to one.
            const alone = len == 1;
            try std.testing.expectEqual(alone, levelsFormLists(&.{1}, repetition[0..len], definition[0..len], null));
        }
    }
}
