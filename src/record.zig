//! Builds Arrow struct arrays from leaf batches and their levels.
//!
//! A `Plan` holds the schema tree of the selected top-level fields and the
//! leaf ranges that `assemble` reads. `assemble` builds one struct array over
//! `rows` root records. The descriptors and the buffers that are built here
//! live in one allocation, the block. The root descriptor's `release` frees the
//! block after the last descriptor of the tree is released, so the array does
//! not refer to the `Plan`, the reader, or the batches it was built from.
//!
//! A flat leaf with a value layout that Arrow shares (booleans, byte arrays,
//! and fixed-width values that need no conversion) is adopted: the array takes
//! the leaf's own decoded batch, which the caller hands over, and points at its
//! first `rows` entries. Nothing is copied, and the batch is released with the
//! array. Other flat leaves are copied by column: their validity bits, values,
//! and offsets move as runs, and their definition levels give the validity of
//! structs above them. A field with repeated nodes is rebuilt one record at a
//! time from its definition and repetition levels: standard structs, three-level
//! lists, and maps, with null parents, empty containers, and nullable elements.
//! Unsupported annotations fail with a named error.

const std = @import("std");

const arrow = @import("arrow.zig");
const batch_mod = @import("batch.zig");
const bits = @import("bits.zig");
const compat = @import("compat.zig");
const decode = @import("decode.zig");
const level_bits = @import("levels.zig");
const logical = @import("logical.zig");
const metadata = @import("metadata.zig");
const reader_mod = @import("reader.zig");
const utf8 = @import("utf8.zig");
const pool_mod = @import("record_pool.zig");
pub const Pool = pool_mod.Pool;
const BlockOwner = pool_mod.BlockOwner;
const releaseArray = pool_mod.releaseArray;

pub const Error = reader_mod.ReadError || arrow.Error || error{ InvalidSchema, UnsupportedLogicalType, TimestampOutOfRange, DecimalOutOfRange, DictionaryUnsupported, ViewUnsupported };

/// Leaf input of `assemble`: entries `[entry, entry_end)` and slots
/// `[slot, slot_end)` of `batch`. `entry` and `slot` advance as records consume
/// them, so a complete assembly leaves them at their ends.
pub const Column = struct {
    batch: *const batch_mod.ColumnChunk,
    entry: usize,
    entry_end: usize,
    slot: usize,
    slot_end: usize,

    /// Every entry and slot of `batch`.
    pub fn ofBatch(batch: *const batch_mod.ColumnChunk) Column {
        return .{ .batch = batch, .entry = 0, .entry_end = batch.len, .slot = 0, .slot_end = batch.value_count };
    }

    fn definition(column: *const Column) Error!u16 {
        if (column.entry >= column.entry_end) return error.InvalidMetadata;
        const batch = column.batch;
        if (batch.definitionLevels()) |levels| return levels[column.entry];
        if (batch.max_definition_level == 0) return 0;
        if (column.slot >= column.slot_end) return error.InvalidMetadata;
        return @intFromBool(!batch.isNull(column.slot));
    }

    fn advance(column: *Column) Error!void {
        if (try column.definition() >= column.batch.element_definition_level) column.slot += 1;
        column.entry += 1;
    }
};

const Kind = enum { primitive, structure, list, map };

/// How a primitive's stored values become Arrow values. Resolved once, when
/// the schema is read, so no value is checked against a format string.
const Value = enum {
    boolean,
    /// BYTE_ARRAY as binary.
    binary,
    /// BYTE_ARRAY annotated as UTF-8; every value is checked.
    utf8,
    /// Stored bytes are the Arrow bytes: fixed-width integers, floats, dates,
    /// times, timestamps, and FIXED_LEN_BYTE_ARRAY.
    fixed,
    /// Decimal stored as INT32, INT64, BYTE_ARRAY, or FIXED_LEN_BYTE_ARRAY.
    decimal,
    /// Deprecated INT96 timestamp, converted to nanoseconds.
    int96,
    /// INT32 holding an 8- or 16-bit integer, narrowed with a range check.
    int8,
    uint8,
    int16,
    uint16,
    /// UNKNOWN: an Arrow null array. Every value is null, and no value is stored.
    unknown,
};

const Node = struct {
    name: []const u8,
    format: []const u8,
    nullable: bool,
    definition: u16,
    repetition: u16,
    /// Absolute file column of a primitive node.
    column: usize = 0,
    /// Leaf range in the plan's columns.
    first_leaf: usize,
    leaf_end: usize,
    kind: Kind,
    children: []*Node = &.{},
    /// Physical type of a primitive node.
    physical: metadata.PhysicalType = .boolean,
    value: Value = .boolean,
    /// Byte width of a fixed-width value; 0 for byte arrays and booleans.
    width: usize = 0,
    /// No node of this subtree repeats, so every leaf has one entry per row
    /// and the subtree is copied by column.
    flat: bool = false,
    /// Position among the plan's adopted leaves, for a leaf that an export can
    /// adopt; null otherwise.
    adopt: ?usize = null,
    /// A flat BYTE_ARRAY leaf exported as a dictionary array: its values are
    /// the int32 indices in the leaf's batch, and the dictionary is `dict_*`.
    dictionary: bool = false,
    /// A flat BYTE_ARRAY leaf exported as a binary or utf-8 view array: `views`
    /// holds its 16-byte views and `sizes` the length of its data buffer.
    view: bool = false,
    /// Exported with 64-bit offsets (`U`, `Z`, `+L`): the 32-bit offsets are
    /// assembled, then widened into the array's own buffer.
    wide: bool = false,

    // State of the current assembly, set by `carve` and `assemble`.
    len: usize = 0,
    nulls: usize = 0,
    /// Bytes of `values` written so far.
    used: usize = 0,
    /// Entries of `offsets` written so far.
    offsets_used: usize = 0,
    validity: []u8 = &.{},
    values: []u8 = &.{},
    offsets: []i32 = &.{},
    /// Dictionary of a dictionary node: `dict_len + 1` offsets and their bytes,
    /// set by `adoptLeaf`.
    dict_offsets: []const i32 = &.{},
    dict_values: []const u8 = &.{},
    dict_len: usize = 0,
    /// Views of a view node and the variadic buffer sizes, set by `carveViews`.
    views: []u8 = &.{},
    sizes: []i64 = &.{},
};

/// Bytes of a dictionary with no entries: the one empty entry that keeps index 0 in range.
const empty_dictionary_bytes = [1]u8{0};

/// What an adopted leaf without any value points at, since its batch may have no buffer.
const no_values: [1]u8 align(64) = .{0};

/// Schema tree of the selected fields, built once per reader and selection.
pub const Plan = struct {
    arena: std.heap.ArenaAllocator,
    root: *Node,
    /// Absolute file column of each selected leaf, in output order.
    leaf_columns: []usize,
    /// The primitive node of each selected leaf, in output order.
    leaves: []*const Node,
    /// Leaf inputs for `assemble`, one per selected leaf. The caller sets them.
    columns: []Column,
    /// Whether flat fields are copied by column. False builds every field one
    /// record at a time, the path of repeated fields; both give the same arrays.
    by_column: bool = true,
    /// Leaf indices of the leaves an export can adopt, in output order.
    adopt_leaves: []usize,
    /// Set by `assemble` for the call in progress: the adopted leaves take their
    /// buffers from the batches it is given.
    adopting: bool = false,

    /// `fields` lists top-level field indices in output order; null selects every field.
    /// `selected` marks the leaves of the file that are read, or is null for all those of the
    /// fields; a struct or a list keeps the children with such leaves, and a map must keep both.
    /// `dictionary` lists the selected top-level fields exported in dictionary form,
    /// and `views` those exported as view arrays.
    pub fn init(allocator: std.mem.Allocator, schema: []const metadata.SchemaNode, column_count: usize, fields: ?[]const usize, selected: ?[]const bool, dictionary: []const usize, views: []const usize) Error!Plan {
        var arena = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();
        const nodes = arena.allocator();
        var index: usize = 0;
        var column: usize = 0;
        const root = try parseNode(nodes, schema, &index, &column, 0, 0, true);
        if (index != schema.len or column != column_count) return error.InvalidSchema;
        var leaf_count = column;
        if (fields) |listed| {
            const children = try nodes.alloc(*Node, listed.len);
            leaf_count = 0;
            for (listed, 0..) |field, i| {
                if (field >= root.children.len) return error.ColumnOutOfRange;
                for (listed[0..i]) |previous| if (previous == field) return error.InvalidSchema;
                const child = root.children[field];
                if (selected) |marked| try prune(child, marked);
                numberLeaves(child, &leaf_count);
                children[i] = child;
            }
            root.children = children;
        }
        root.first_leaf = 0;
        root.leaf_end = leaf_count;
        for (root.children) |child| _ = markFlat(child);
        for (root.children) |child| try checkNullLeaves(child);
        for (dictionary) |field| {
            const child = try selectedChild(root, fields, field);
            if (child.kind != .primitive or !child.flat or (child.value != .binary and child.value != .utf8)) return error.DictionaryUnsupported;
            child.dictionary = true;
        }
        for (views) |field| {
            const child = try selectedChild(root, fields, field);
            if (child.kind != .primitive or !child.flat or (child.value != .binary and child.value != .utf8)) return error.ViewUnsupported;
            if (child.dictionary) return error.InvalidSchema;
            child.view = true;
        }
        const leaf_columns = try nodes.alloc(usize, leaf_count);
        const leaves = try nodes.alloc(*const Node, leaf_count);
        collectLeaves(root, leaf_columns, leaves);
        const columns = try nodes.alloc(Column, leaf_count);
        const adopt_leaves = try nodes.alloc(usize, leaf_count);
        var adopted: usize = 0;
        markAdoptable(root, adopt_leaves, &adopted);
        return .{ .arena = arena, .root = root, .leaf_columns = leaf_columns, .leaves = leaves, .columns = columns, .adopt_leaves = adopt_leaves[0..adopted] };
    }

    pub fn deinit(plan: *Plan) void {
        plan.arena.deinit();
        plan.* = undefined;
    }

    /// Exports the byte-array fields that are neither dictionary nor view arrays,
    /// and the lists, with 64-bit offsets. Maps keep 32-bit offsets, as Arrow's
    /// map type does. Called before the first batch, so every batch of a stream
    /// has the same schema.
    pub fn useLargeOffsets(plan: *Plan) void {
        markWide(plan.root);
    }

    /// Exports the struct schema of the selected fields. The result owns its
    /// memory and releases independently of the plan.
    pub fn exportSchema(plan: *const Plan, allocator: std.mem.Allocator) Error!arrow.Schema {
        const owner = try SchemaOwner.init(allocator);
        errdefer owner.destroy();
        return exportSchemaNode(owner, plan.root);
    }
};

/// Gives each list and each plain byte-array node 64-bit offsets, and its Arrow format.
fn markWide(node: *Node) void {
    for (node.children) |child| markWide(child);
    switch (node.kind) {
        .list => {
            node.wide = true;
            node.format = "+L";
        },
        .primitive => if (isByteArray(node) and !node.view) {
            node.wide = true;
            node.format = if (node.value == .utf8) "U" else "Z";
        },
        .structure, .map => {},
    }
}

/// Refuses an UNKNOWN leaf under a repeated field: its nulls are counted per row
/// of a flat field only.
fn checkNullLeaves(node: *const Node) Error!void {
    if (node.kind == .primitive) {
        if (node.value == .unknown and !node.flat) return error.UnsupportedNesting;
        return;
    }
    for (node.children) |child| try checkNullLeaves(child);
}

/// The root child of the top-level field `field`, which `fields` maps to an
/// output position when it selects some fields.
fn selectedChild(root: *const Node, fields: ?[]const usize, field: usize) Error!*Node {
    const position = if (fields) |selected| (std.mem.indexOfScalar(usize, selected, field) orelse return error.ColumnOutOfRange) else field;
    if (position >= root.children.len) return error.ColumnOutOfRange;
    return root.children[position];
}

/// Builds the struct array over `rows` root records from `plan.columns`, which
/// must hold the leaf ranges of those rows. The array owns one block, taken from
/// `pool` when it is given and allocated from `allocator` otherwise. The block
/// must outlive every descriptor of the array, which `allocator` and `pool` ensure.
///
/// `taken` is empty, or holds one batch per entry of `plan.adopt_leaves`: the
/// window of that leaf. Its column must cover the batch's first `rows` records
/// from slot 0. The array adopts those batches but for their levels, which no array
/// needs: on success `taken` is left with those alone. On error `taken` is unchanged
/// and the caller keeps it, and the block is returned to where it came from.
pub fn assemble(allocator: std.mem.Allocator, plan: *Plan, rows: usize, pool: ?*Pool, taken: []batch_mod.ColumnChunk) Error!arrow.Array {
    const adopting = taken.len != 0;
    if (adopting and (!plan.by_column or taken.len != plan.adopt_leaves.len)) return error.InvalidMetadata;
    plan.adopting = adopting;
    defer plan.adopting = false;
    for (plan.columns, plan.leaves) |column, leaf| {
        try checkColumn(column);
        // A dictionary's values are checked in its adopted window (`adoptDictionary`).
        if (leaf.value == .utf8 and !leaf.dictionary) try checkUtf8(column);
        if ((leaf.dictionary or leaf.view) and !adopting) return error.InvalidMetadata;
    }
    const root = plan.root;
    var measure: Measure = .{};
    try measure.add(1, @sizeOf(BlockOwner));
    if (adopting) try measure.add(taken.len, @sizeOf(batch_mod.ColumnChunk));
    try measureNode(plan, root, true, rows, &measure);
    const block = if (pool) |shared| try shared.take(measure.bytes) else try allocator.alignedAlloc(u8, .@"64", measure.bytes);
    errdefer if (pool) |shared| shared.give(block) else allocator.free(block);
    var fixed = std.heap.FixedBufferAllocator.init(block);
    const block_allocator = fixed.allocator();
    const owner = try block_allocator.create(BlockOwner);
    owner.* = .{ .allocator = allocator, .block = block, .references = measure.arrays, .pool = pool };
    if (adopting) {
        owner.kept = try block_allocator.alloc(batch_mod.ColumnChunk, taken.len);
        @memset(owner.kept, .{});
    }
    try carve(block_allocator, plan, root, true, rows);
    try fill(plan, root, rows);
    const array = try describe(block_allocator, root, owner);
    // Nothing below can fail: the array now owns the adopted batches.
    for (owner.kept, taken) |*kept, *source| {
        kept.* = source.*;
        kept.def_levels = .empty;
        kept.rep_levels = .empty;
        source.* = .{ .def_levels = source.def_levels, .rep_levels = source.rep_levels };
    }
    if (pool) |shared| shared.references += 1;
    return array.*;
}

/// Sizes the block. Each allocation is charged 64 bytes of alignment slack.
const Measure = struct {
    bytes: usize = 0,
    arrays: usize = 0,

    fn add(measure: *Measure, count: usize, size: usize) Error!void {
        const total = std.math.mul(usize, count, size) catch return error.OffsetOverflow;
        const with_slack = std.math.add(usize, total, 64) catch return error.OffsetOverflow;
        measure.bytes = std.math.add(usize, measure.bytes, with_slack) catch return error.OffsetOverflow;
    }
};

fn measureNode(plan: *const Plan, node: *const Node, is_root: bool, rows: usize, measure: *Measure) Error!void {
    measure.arrays += 1;
    const count: usize = bufferCount(node);
    try measure.add(1, @sizeOf(arrow.Array));
    try measure.add(count, @sizeOf(?*const anyopaque));
    if (node.children.len > 0) try measure.add(node.children.len, @sizeOf(*arrow.Array));
    if (adopts(plan, node)) {
        if (node.dictionary) {
            measure.arrays += 1;
            try measure.add(1, @sizeOf(arrow.Array));
            try measure.add(3, @sizeOf(?*const anyopaque));
        }
        if (node.view) {
            try measure.add(1, try viewBytes(rows));
            try measure.add(1, @sizeOf(i64));
        }
        if (node.wide) try measure.add(1, try wideOffsetBytes(plan.columns[node.first_leaf].slot_end));
        return;
    }
    const entries = entriesOf(plan, node, is_root, rows);
    if (!is_root) try measure.add(1, (entries + 7) / 8);
    switch (node.kind) {
        .structure => {},
        .list, .map => try measure.add(1, try offsetBytes(entries)),
        .primitive => if (isByteArray(node)) {
            try measure.add(1, try offsetBytes(entries));
            try measure.add(1, try valueBytes(plan, node));
        } else if (isBool(node)) {
            try measure.add(1, (entries + 7) / 8);
        } else {
            try measure.add(1, std.math.mul(usize, entries, node.width) catch return error.OffsetOverflow);
        },
    }
    if (node.wide) try measure.add(1, try wideOffsetBytes(entries));
    for (node.children) |child| try measureNode(plan, child, false, rows, measure);
}

/// Bytes of the views of `rows` values.
fn viewBytes(rows: usize) Error!usize {
    return std.math.mul(usize, rows, arrow.view_bytes) catch error.OffsetOverflow;
}

fn offsetBytes(entries: usize) Error!usize {
    const count = std.math.add(usize, entries, 1) catch return error.OffsetOverflow;
    return std.math.mul(usize, count, @sizeOf(i32)) catch return error.OffsetOverflow;
}

/// Bytes of the 64-bit offsets of `entries` entries, which a wide node exports.
fn wideOffsetBytes(entries: usize) Error!usize {
    const count = std.math.add(usize, entries, 1) catch return error.OffsetOverflow;
    return std.math.mul(usize, count, @sizeOf(i64)) catch return error.OffsetOverflow;
}

/// Allocates the data buffers of every node and zeroes what is read before
/// it is written: validity bitmaps and boolean values.
fn carve(allocator: std.mem.Allocator, plan: *const Plan, node: *Node, is_root: bool, rows: usize) Error!void {
    if (adopts(plan, node)) {
        try adoptLeaf(node, plan.columns[node.first_leaf], rows);
        if (node.view) try carveViews(allocator, node, rows);
        return;
    }
    node.len = 0;
    node.nulls = 0;
    node.used = 0;
    node.offsets_used = 0;
    const entries = entriesOf(plan, node, is_root, rows);
    if (!is_root) {
        node.validity = try allocator.alignedAlloc(u8, .@"64", (entries + 7) / 8);
        bits.fillBytes(node.validity, 0);
    }
    switch (node.kind) {
        .structure => {},
        .list, .map => {
            node.offsets = try carveOffsets(allocator, entries);
            node.offsets_used = 1;
        },
        .primitive => if (isByteArray(node)) {
            node.offsets = try carveOffsets(allocator, entries);
            node.offsets_used = 1;
            node.values = try allocator.alignedAlloc(u8, .@"64", try valueBytes(plan, node));
        } else if (isBool(node)) {
            node.values = try allocator.alignedAlloc(u8, .@"64", (entries + 7) / 8);
            bits.fillBytes(node.values, 0);
        } else {
            node.values = try allocator.alignedAlloc(u8, .@"64", entries * node.width);
        },
    }
    for (node.children) |child| try carve(allocator, plan, child, false, rows);
}

/// Writes the views of an adopted view leaf from its window, which holds `rows`
/// values. The views point into the window's bytes, which the array adopts, so
/// the data buffer is the whole window and its length is the variadic size.
fn carveViews(allocator: std.mem.Allocator, node: *Node, rows: usize) Error!void {
    node.views = try allocator.alignedAlloc(u8, .@"64", try viewBytes(rows));
    node.sizes = try allocator.alloc(i64, 1);
    node.sizes[0] = @intCast(node.values.len);
    arrow.fillViews(node.views, node.offsets, node.values);
}

fn carveOffsets(allocator: std.mem.Allocator, entries: usize) Error![]i32 {
    const offsets = try allocator.alignedAlloc(i32, .@"64", entries + 1);
    offsets[0] = 0;
    return offsets;
}

/// Whether `node` is an adopted leaf of this call: its buffers come from the
/// batch it was given, not from the block.
fn adopts(plan: *const Plan, node: *const Node) bool {
    return plan.adopting and node.adopt != null;
}

/// Points an adopted leaf at the slots of the first `records` records of its batch: one for
/// each record, or for each element of a repeated leaf. The batch's validity bits and values
/// are the bits and bytes the copy would write, and its byte-array offsets start at zero, so
/// nothing is rebased. The nulls are counted over the slots the array takes.
fn adoptLeaf(node: *Node, column: Column, records: usize) Error!void {
    if (column.entry != 0 or column.slot != 0 or (node.flat and (column.entry_end != records or column.slot_end != records))) return error.InvalidMetadata;
    const batch = column.batch;
    const rows = column.slot_end;
    node.len = rows;
    node.nulls = 0;
    node.used = 0;
    node.offsets_used = 0;
    if (batch.null_slots != 0) {
        if (batch.validity_bits.items.len * 8 < rows) return error.InvalidMetadata;
        node.validity = batch.validity_bits.items;
        node.nulls = rows - bits.count(node.validity, 0, rows);
    }
    if (node.dictionary) return adoptDictionary(node, batch, rows);
    switch (node.value) {
        .boolean => {
            if (batch.value_bytes.items.len * 8 < rows) return error.InvalidMetadata;
            node.values = batch.value_bytes.items;
        },
        .fixed => {
            if (batch.value_bytes.items.len < rows * node.width) return error.InvalidMetadata;
            node.values = batch.value_bytes.items;
        },
        .binary, .utf8 => {
            if (batch.offsets.items.len < rows + 1 or batch.offsets.items[0] != 0) return error.InvalidMetadata;
            const end = batch.offsets.items[rows];
            if (end > std.math.maxInt(i32)) return error.OffsetOverflow;
            if (batch.bytes.items.len < end) return error.InvalidMetadata;
            node.offsets = @as([*]i32, @ptrCast(batch.offsets.items.ptr))[0 .. rows + 1];
            node.values = batch.bytes.items;
            node.offsets_used = rows + 1;
            node.used = end;
        },
        else => return error.InvalidMetadata,
    }
    if (node.values.len == 0) node.values = @constCast(no_values[0..0]);
}

/// Points a dictionary node at the first `rows` indices of its batch and at the
/// dictionary entries they reference: the first `dictionaryLen(rows)` entries of
/// the batch's dictionary, whose offsets the batch keeps as they are. A utf8
/// node's entries are checked here, since they are the only values it exports.
fn adoptDictionary(node: *Node, batch: *const batch_mod.ColumnChunk, rows: usize) Error!void {
    if (!batch.dictionary or batch.value_bytes.items.len < rows * @sizeOf(u32)) return error.InvalidMetadata;
    node.values = batch.value_bytes.items;
    const count = batch.dictionaryLen(rows);
    node.dict_len = count;
    if (count == 0) {
        node.dict_offsets = @as([*]const i32, @ptrCast(&batch_mod.empty_dictionary_offsets))[0..2];
        node.dict_values = &empty_dictionary_bytes;
        return;
    }
    const ends = batch.dict_offsets.items;
    if (ends.len < count + 1 or ends[0] != 0) return error.InvalidMetadata;
    if (ends[count] > std.math.maxInt(i32)) return error.OffsetOverflow;
    if (batch.bytes.items.len < ends[count]) return error.InvalidMetadata;
    node.dict_offsets = @as([*]const i32, @ptrCast(ends.ptr))[0 .. count + 1];
    node.dict_values = batch.bytes.items[0..ends[count]];
    if (node.value == .utf8) {
        // Every entry is whole UTF-8, so no entry starts inside a character.
        if (!utf8.isValid(node.dict_values)) return error.InvalidArray;
        for (ends[1..count]) |end| {
            if (end < node.dict_values.len and node.dict_values[end] & 0xc0 == 0x80) return error.InvalidArray;
        }
    }
}

/// Creates the descriptors after the data is filled. The root descriptor is the
/// first one the owner counts, and each descriptor releases exactly once.
fn describe(allocator: std.mem.Allocator, node: *Node, owner: *BlockOwner) Error!*arrow.Array {
    const array = try allocator.create(arrow.Array);
    const count = bufferCount(node);
    const buffers = try allocator.alloc(?*const anyopaque, count);
    if (count > 0) buffers[0] = if (node.nulls == 0) null else @ptrCast(node.validity.ptr);
    if (node.view) {
        buffers[1] = @ptrCast(node.views.ptr);
        buffers[2] = @ptrCast(node.values.ptr);
        buffers[3] = @ptrCast(node.sizes.ptr);
    } else {
        if (count > 1) buffers[1] = if (node.wide) @ptrCast((try widenOffsets(allocator, node.offsets)).ptr) else if (node.kind == .list or node.kind == .map or isByteArray(node)) @ptrCast(node.offsets.ptr) else @ptrCast(node.values.ptr);
        if (count == 3) buffers[2] = @ptrCast(node.values.ptr);
    }
    const children = try allocator.alloc(*arrow.Array, node.children.len);
    for (node.children, children) |child, *slot| slot.* = try describe(allocator, child, owner);
    array.* = .{
        .length = @intCast(node.len),
        .null_count = @intCast(node.nulls),
        .n_buffers = @intCast(count),
        .buffers = buffers.ptr,
        .n_children = @intCast(children.len),
        .children = if (children.len == 0) null else children.ptr,
        .dictionary = if (node.dictionary) try describeDictionary(allocator, node, owner) else null,
        .release = releaseArray,
        .private_data = owner,
    };
    return array;
}

/// The 64-bit copy of an offsets buffer, in the block that the array owns.
fn widenOffsets(allocator: std.mem.Allocator, offsets: []const i32) Error![]i64 {
    const wide = try allocator.alignedAlloc(i64, .@"64", offsets.len);
    for (wide, offsets) |*item, value| item.* = value;
    return wide;
}

/// Creates the dictionary array of a dictionary node, which holds `dict_len`
/// entries in the offsets and bytes that `adoptLeaf` set.
fn describeDictionary(allocator: std.mem.Allocator, node: *const Node, owner: *BlockOwner) Error!*arrow.Array {
    const array = try allocator.create(arrow.Array);
    const buffers = try allocator.alloc(?*const anyopaque, 3);
    buffers[0] = null;
    buffers[1] = @ptrCast(node.dict_offsets.ptr);
    buffers[2] = @ptrCast(node.dict_values.ptr);
    array.* = .{
        .length = @intCast(node.dict_len),
        .null_count = 0,
        .n_buffers = 3,
        .buffers = buffers.ptr,
        .release = releaseArray,
        .private_data = owner,
    };
    return array;
}

/// The buffers of a node's array. A null array has none, not even a bitmap.
fn bufferCount(node: *const Node) usize {
    return switch (node.kind) {
        .structure => 1,
        .list, .map => 2,
        .primitive => if (node.value == .unknown) 0 else if (node.view) 4 else if (isByteArray(node)) 3 else 2,
    };
}

// --- Filling ---

fn fill(plan: *Plan, root: *Node, rows: usize) Error!void {
    root.len = rows;
    for (root.children) |child| {
        if (child.flat and plan.by_column) {
            try copyFlat(plan, child, rows);
        } else if (plan.by_column) {
            try fillNested(plan, child, 0, 0, rows);
        } else {
            for (0..rows) |_| try visit(plan.columns, child);
        }
    }
    for (plan.columns) |column| if (column.entry != column.entry_end or column.slot != column.slot_end) return error.InvalidMetadata;
}

/// Fills a node of a field with repeated nodes, from the levels of its leaves,
/// without visiting values one at a time. The node has `rows` instances, one for
/// each instance of its context: a record of the root, or an element of the
/// enclosing list. An instance of the context starts at an entry whose
/// repetition level is at most `context_rep` and whose definition level is at
/// least `context_def`. Entries below that definition level belong to a null
/// ancestor and start no instance.
///
/// An instance is null where its level is below the node's. That of a node that is not
/// nullable is so only inside a null struct, whose level the node shares.
///
/// A struct's validity and a list's offsets come from the entries of its first
/// leaf, one pass each. A list's element count is the number of entries that
/// start an element, so its element instances are the next context. A primitive
/// has one slot per instance of its context, so its slots are copied as runs.
fn fillNested(plan: *Plan, node: *Node, context_rep: u16, context_def: u16, rows: usize) Error!void {
    node.len = rows;
    // A leaf's null count comes from its values: `carve` clears it, and an adopted leaf keeps its own.
    if (node.kind != .primitive) node.nulls = 0;
    switch (node.kind) {
        .structure => {
            if (node.first_leaf == node.leaf_end) {
                // A group without leaves has no levels to take validity from.
                if (rows > 0) return error.InvalidMetadata;
                return;
            }
            try structRows(plan, node, context_rep, context_def, rows);
            for (node.children) |child| try fillNested(plan, child, context_rep, context_def, rows);
        },
        .list, .map => {
            const elements = try listRows(plan, node, context_rep, context_def, rows);
            try fillNested(plan, node.children[0], context_rep + 1, node.definition + 1, elements);
        },
        .primitive => try primitiveRows(plan, node, rows),
    }
}

/// The definition and repetition levels of the entry at `entry`, whose value
/// slot is `slot`. A flat leaf has no repetition levels, and without definition
/// levels its slots give them.
fn levelsAt(column: Column, entry: usize, slot: usize) struct { definition: u16, repetition: u16 } {
    const batch = column.batch;
    const definition: u16 = if (batch.definitionLevels()) |levels| levels[entry] else if (batch.max_definition_level == 0) 0 else @intFromBool(!batch.isNull(slot));
    const repetition: u16 = if (batch.repetitionLevels()) |levels| levels[entry] else 0;
    return .{ .definition = definition, .repetition = repetition };
}

/// Sets the validity of a struct over `rows` instances from the entries of its
/// first leaf, and checks that a null struct holds no value in any leaf below it.
fn structRows(plan: *Plan, node: *Node, context_rep: u16, context_def: u16, rows: usize) Error!void {
    const column = plan.columns[node.first_leaf];
    if (node.validity.len * 8 < rows) return error.InvalidMetadata;
    var row: usize = 0;
    var nulls: usize = 0;
    var instances = Instances.init(column, context_rep, context_def) orelse return structRowsBySlot(plan, node, context_rep, context_def, rows);
    while (instances.next()) |step| {
        const valid = level_bits.atLeast(step.definitions, node.definition);
        const missing = @popCount(step.starts & ~valid);
        const count = @popCount(step.starts);
        if (count > rows - row) return error.InvalidMetadata;
        bits.store(node.validity, row, level_bits.pack(valid, step.starts), count);
        nulls += missing;
        row += count;
    }
    if (row != rows) return error.InvalidMetadata;
    node.nulls = nulls;
    if (nulls == 0) return;
    for (plan.columns[node.first_leaf..node.leaf_end]) |leaf| {
        try checkNullRows(leaf, node, context_rep, context_def, rows);
    }
}

/// Walks the entries of a leaf a block at a time, and marks those that start an
/// instance of the node that the leaf lies under.
const Instances = struct {
    definitions: []const u16,
    repetitions: ?[]const u16,
    context_rep: u16,
    context_def: u16,

    const Step = struct {
        definitions: []const u16,
        /// The entries' repetition levels, or null when the leaf has none.
        repetitions: ?[]const u16,
        /// The entries that start an instance.
        starts: u64,
    };

    /// Null when the leaf keeps no definition levels, so its slots give them.
    fn init(column: Column, context_rep: u16, context_def: u16) ?Instances {
        const definitions = column.batch.definitionLevels() orelse return null;
        const repetitions = column.batch.repetitionLevels();
        return .{
            .definitions = definitions[column.entry..column.entry_end],
            .repetitions = if (repetitions) |all| all[column.entry..column.entry_end] else null,
            .context_rep = context_rep,
            .context_def = context_def,
        };
    }

    fn next(instances: *Instances) ?Step {
        const count = @min(level_bits.block, instances.definitions.len);
        if (count == 0) return null;
        const definitions = instances.definitions[0..count];
        instances.definitions = instances.definitions[count..];
        var starts = level_bits.atLeast(definitions, instances.context_def);
        var step: Step = .{ .definitions = definitions, .repetitions = null, .starts = undefined };
        if (instances.repetitions) |all| {
            step.repetitions = all[0..count];
            instances.repetitions = all[count..];
            starts &= level_bits.atMost(all[0..count], instances.context_rep);
        }
        step.starts = starts;
        return step;
    }
};

/// `structRows` for a leaf without definition levels.
fn structRowsBySlot(plan: *Plan, node: *Node, context_rep: u16, context_def: u16, rows: usize) Error!void {
    const column = plan.columns[node.first_leaf];
    var row: usize = 0;
    var nulls: usize = 0;
    var slot = column.slot;
    for (column.entry..column.entry_end) |entry| {
        const level = levelsAt(column, entry, slot);
        if (level.repetition <= context_rep and level.definition >= context_def) {
            if (row == rows) return error.InvalidMetadata;
            const valid = level.definition >= node.definition;
            bits.set(node.validity, row, valid);
            nulls += @intFromBool(!valid);
            row += 1;
        }
        slot += @intFromBool(level.definition >= column.batch.element_definition_level);
    }
    if (row != rows) return error.InvalidMetadata;
    node.nulls = nulls;
    if (nulls == 0) return;
    for (plan.columns[node.first_leaf..node.leaf_end]) |leaf| {
        try checkNullRows(leaf, node, context_rep, context_def, rows);
    }
}

/// Checks that `column` holds no value at the rows where the struct `node` is
/// null: each such row has a definition level below the struct's.
fn checkNullRows(column: Column, node: *const Node, context_rep: u16, context_def: u16, rows: usize) Error!void {
    var row: usize = 0;
    if (Instances.init(column, context_rep, context_def)) |walk| {
        var instances = walk;
        while (instances.next()) |step| {
            const count = @popCount(step.starts);
            if (count > rows - row) return error.InvalidMetadata;
            // An instance whose level reaches the struct's must be one where it is not null.
            const reached = level_bits.pack(level_bits.atLeast(step.definitions, node.definition), step.starts);
            if (reached & ~bits.load64(node.validity, row) != 0) return error.InvalidMetadata;
            row += count;
        }
        return if (row != rows) error.InvalidMetadata;
    }
    var slot = column.slot;
    for (column.entry..column.entry_end) |entry| {
        const level = levelsAt(column, entry, slot);
        if (level.repetition <= context_rep and level.definition >= context_def) {
            if (row == rows) return error.InvalidMetadata;
            if (!bits.get(node.validity, row) and level.definition >= node.definition) return error.InvalidMetadata;
            row += 1;
        }
        slot += @intFromBool(level.definition >= column.batch.element_definition_level);
    }
    if (row != rows) return error.InvalidMetadata;
}

/// Sets the validity and offsets of a list or map over `rows` instances from the
/// entries of its first leaf, and returns its element count. Each element of
/// the list starts with an entry at the list's repetition level plus one, at or
/// above the definition level where the list has an element.
fn listRows(plan: *Plan, node: *Node, context_rep: u16, context_def: u16, rows: usize) Error!usize {
    const column = plan.columns[node.first_leaf];
    if (node.validity.len * 8 < rows or node.offsets.len < rows + 1) return error.InvalidMetadata;
    const element_def = node.definition + 1;
    var row: usize = 0;
    var nulls: usize = 0;
    var elements: usize = 0;
    // A leaf below a list is repeated, so it keeps both kinds of level.
    var instances = Instances.init(column, context_rep, context_def) orelse return error.InvalidMetadata;
    while (instances.next()) |step| {
        const repetitions = step.repetitions orelse return error.InvalidMetadata;
        const valid = level_bits.atLeast(step.definitions, node.definition);
        const starts_element = level_bits.atMost(repetitions, context_rep + 1) & level_bits.atLeast(step.definitions, element_def);
        const missing = @popCount(step.starts & ~valid);
        const count = @popCount(step.starts);
        if (count > rows - row) return error.InvalidMetadata;
        const total = elements + @popCount(starts_element);
        if (total > std.math.maxInt(i32)) return error.OffsetOverflow;
        bits.store(node.validity, row, level_bits.pack(valid, step.starts), count);
        nulls += missing;
        // A list begins at the elements that start before it.
        var starts = step.starts;
        while (starts != 0) : (starts &= starts - 1) {
            const before = starts_element & ((starts & (~starts +% 1)) - 1);
            node.offsets[row] = @intCast(elements + @popCount(before));
            row += 1;
        }
        elements = total;
    }
    // Every element lies in a list, so none starts before the first.
    if (rows > 0 and row > 0 and node.offsets[0] != 0) return error.InvalidMetadata;
    if (row != rows) return error.InvalidMetadata;
    node.offsets[rows] = std.math.cast(i32, elements) orelse return error.OffsetOverflow;
    node.offsets_used = rows + 1;
    node.nulls = nulls;
    return elements;
}

/// Copies the slots of a primitive node over `rows` instances of its context.
/// A leaf below a repeated node has one slot per element, nulls included, so
/// its slot range is its instances.
fn primitiveRows(plan: *Plan, node: *Node, rows: usize) Error!void {
    const column = &plan.columns[node.first_leaf];
    if (column.slot_end - column.slot != rows) return error.InvalidMetadata;
    if (adopts(plan, node)) {
        // An adopted leaf's buffers are its window's own, set up by `carve`; copying would copy them onto themselves.
        column.entry = column.entry_end;
        column.slot = column.slot_end;
        return;
    }
    if (rows == 0) {
        // Nothing to copy; a byte array still needs its single zero offset.
        node.offsets_used = if (isByteArray(node)) 1 else 0;
        if (isByteArray(node)) node.offsets[0] = 0;
        column.entry = column.entry_end;
        column.slot = column.slot_end;
        return;
    }
    try copySlots(node, column.*, rows);
    column.entry = column.entry_end;
    column.slot = column.slot_end;
}

/// Fills a flat node of `rows` records from its leaves, one run per leaf. A
/// struct's validity comes from its first leaf's definition levels, and a
/// leaf's own validity from its slots, so a leaf under a null struct is null
/// as well. Struct validity is computed before the leaves below it are consumed.
fn copyFlat(plan: *Plan, node: *Node, rows: usize) Error!void {
    node.len = rows;
    if (node.first_leaf == node.leaf_end) {
        // A group without leaves has no level entries to take validity from.
        if (rows > 0) return error.InvalidMetadata;
        return;
    }
    if (node.kind == .primitive) {
        const column = &plan.columns[node.first_leaf];
        if (adopts(plan, node)) {
            // Adopted leaves were set up by `carve`; only their levels are consumed.
            column.entry = column.entry_end;
            column.slot = column.slot_end;
            return;
        }
        return copyLeaf(node, column, rows);
    }
    try structValidity(node, plan.columns[node.first_leaf], rows);
    if (node.nulls != 0) try checkNullSpan(plan, node, rows);
    for (node.children) |child| try copyFlat(plan, child, rows);
}

/// Sets the validity bits of a struct from the definition levels of `column`,
/// its first leaf: a record is valid where the level reaches the struct's own.
fn structValidity(node: *Node, column: Column, rows: usize) Error!void {
    if (column.entry_end - column.entry != rows or column.slot_end - column.slot != rows) return error.InvalidMetadata;
    if (node.validity.len * 8 < rows) return error.InvalidMetadata;
    const batch = column.batch;
    var nulls: usize = 0;
    if (node.definition == 0) {
        bits.fill(node.validity, 0, rows, true);
    } else if (batch.definitionLevels()) |levels| {
        for (levels[column.entry..][0..rows], 0..) |level, row| {
            const valid = level >= node.definition;
            bits.set(node.validity, row, valid);
            nulls += @intFromBool(!valid);
        }
    } else {
        // Without a level stream the leaf's definition is 0 or 1, and its
        // validity bits give that level.
        for (0..rows) |row| {
            const valid = !batch.isNull(column.slot + row);
            bits.set(node.validity, row, valid);
            nulls += @intFromBool(!valid);
        }
    }
    node.nulls = nulls;
}

/// The definition level of `row` of `column`, as `visit` reads it.
fn definitionAt(column: Column, row: usize) u16 {
    const batch = column.batch;
    if (batch.definitionLevels()) |levels| return levels[column.entry + row];
    if (batch.max_definition_level == 0) return 0;
    return @intFromBool(!batch.isNull(column.slot + row));
}

/// Where the struct `node` is null, every leaf below it must sit below the
/// struct's definition level, which `visit` requires when it nulls a struct.
fn checkNullSpan(plan: *const Plan, node: *const Node, rows: usize) Error!void {
    for (plan.columns[node.first_leaf..node.leaf_end]) |column| {
        for (0..rows) |row| {
            if (bits.get(node.validity, row)) continue;
            if (definitionAt(column, row) >= node.definition) return error.InvalidMetadata;
        }
    }
}

/// Copies one leaf of `rows` records: its validity bits, then its values. Null
/// slots of the source hold zero, an empty byte array, or zero bytes, which
/// are the values of null records, so the runs need no correction. Decimals
/// and INT96 values are converted from their bytes, so they write null slots
/// as zero and check only the valid ones.
fn copyLeaf(node: *Node, column: *Column, rows: usize) Error!void {
    if (column.entry_end - column.entry != rows or column.slot_end - column.slot != rows) return error.InvalidMetadata;
    defer {
        column.entry = column.entry_end;
        column.slot = column.slot_end;
    }
    try copySlots(node, column.*, rows);
}

/// Copies the `rows` value slots of `column` into `node`: the slot range that
/// `copyLeaf` copies, for a leaf whose slots are its rows.
fn copySlots(node: *Node, column: Column, rows: usize) Error!void {
    const batch = column.batch;
    node.len = rows;
    if (batch.null_slots != 0) {
        bits.copy(node.validity, 0, batch.validity_bits.items, column.slot, rows);
        node.nulls = rows - bits.count(node.validity, 0, rows);
    }
    switch (node.value) {
        .boolean => bits.copy(node.values, 0, batch.value_bytes.items, column.slot, rows),
        .binary, .utf8 => try copyVariable(node, column, rows),
        .fixed => {
            const width = node.width;
            const from = column.slot * width;
            if (batch.value_bytes.items.len < from + rows * width) return error.InvalidMetadata;
            @memcpy(node.values[0 .. rows * width], batch.value_bytes.items[from..][0 .. rows * width]);
        },
        .decimal => switch (node.physical) {
            .int32 => try copyDecimal(.int32, node, column, rows),
            .int64 => try copyDecimal(.int64, node, column, rows),
            else => if (batch.physical_type == .fixed_len_byte_array and batch.type_length >= 1 and batch.type_length <= 8)
                try copyDecimalWindow(node, column, rows)
            else
                try copyDecimal(.bytes, node, column, rows),
        },
        .int96 => try copyInt96(node, column, rows),
        .int8 => try copyNarrow(i8, node, column, rows),
        .uint8 => try copyNarrow(u8, node, column, rows),
        .int16 => try copyNarrow(i16, node, column, rows),
        .uint16 => try copyNarrow(u16, node, column, rows),
        .unknown => try copyUnknown(node, column, rows),
    }
}

/// Copies `rows` slots of an UNKNOWN leaf. Each must be null: the column stores no values.
fn copyUnknown(node: *Node, column: Column, rows: usize) Error!void {
    const batch = column.batch;
    for (0..rows) |row| if (!batch.isNull(column.slot + row)) return error.InvalidMetadata;
    node.nulls = rows;
}

/// Copies the offsets of `rows` byte-array values rebased to zero, then their bytes in one run.
fn copyVariable(node: *Node, column: Column, rows: usize) Error!void {
    const batch = column.batch;
    if (batch.offsets.items.len < column.slot_end + 1) return error.InvalidMetadata;
    const source = batch.offsets.items[column.slot .. column.slot + rows + 1];
    const base = source[0];
    const end = source[rows];
    if (end - base > std.math.maxInt(i32)) return error.OffsetOverflow;
    if (batch.bytes.items.len < end) return error.InvalidMetadata;
    for (node.offsets[0..source.len], source) |*out, offset| out.* = @intCast(offset - base);
    @memcpy(node.values[0 .. end - base], batch.bytes.items[base..end]);
    node.offsets_used = rows + 1;
    node.used = end - base;
}

/// Where the source of a decimal is stored.
const DecimalSource = enum { int32, int64, bytes };

/// One decimal value from `slot` of `batch`.
fn decimalAt(comptime source: DecimalSource, batch: *const batch_mod.ColumnChunk, slot: usize) Error!i128 {
    return switch (source) {
        .int32 => @as(i128, std.mem.readInt(i32, batch.value_bytes.items[slot * 4 ..][0..4], .little)),
        .int64 => @as(i128, std.mem.readInt(i64, batch.value_bytes.items[slot * 8 ..][0..8], .little)),
        .bytes => try logical.decimalToI128(batch.byteArray(slot)),
    };
}

fn copyDecimal(comptime source: DecimalSource, node: *Node, column: Column, rows: usize) Error!void {
    const batch = column.batch;
    if (source != .bytes) {
        // A null slot holds zero, which widens to zero, so every slot is converted alike.
        const T = if (source == .int32) i32 else i64;
        const size = @sizeOf(T);
        const values = batch.value_bytes.items;
        if (values.len < (column.slot + rows) * size) return error.InvalidMetadata;
        const slots = values[column.slot * size ..][0 .. rows * size];
        for (0..rows) |row| writeWide(node.values[row * 16 ..][0..16], std.mem.readInt(T, slots[row * size ..][0..size], .little));
        return;
    }
    for (0..rows) |row| {
        const out = node.values[row * 16 ..][0..16];
        if (batch.isNull(column.slot + row)) {
            @memset(out, 0);
            continue;
        }
        bits.storeAs(i128, out, std.mem.nativeToLittle(i128, try decimalAt(source, batch, column.slot + row)));
    }
}

/// Writes a value of at most 64 bits as a decimal of 128, in two words.
inline fn writeWide(out: *[16]u8, value: i64) void {
    std.mem.writeInt(i64, out[0..8], value, .little);
    std.mem.writeInt(i64, out[8..16], value >> 63, .little);
}

/// Copies decimals stored as fixed-width values of 1 to 8 bytes: one load per
/// value. A value whose 8-byte window would pass the buffer takes the general
/// conversion. A null slot holds zeros, which convert to zero.
noinline fn copyDecimalWindow(node: *Node, column: Column, rows: usize) Error!void {
    const batch = column.batch;
    const width: usize = batch.type_length;
    const values = batch.value_bytes.items;
    if (values.len < (column.slot + rows) * width) return error.InvalidMetadata;
    // The slots whose window lies inside the buffer.
    const windows = if (values.len < 8) 0 else (values.len - 8) / width + 1;
    const loaded = @min(rows, windows -| column.slot);
    for (0..loaded) |row| {
        const window = values[(column.slot + row) * width ..][0..8];
        writeWide(node.values[row * 16 ..][0..16], logical.decimalWindow(window, width));
    }
    for (loaded..rows) |row| {
        const value = try logical.decimalToI128(batch.byteArray(column.slot + row));
        bits.storeAs(i128, node.values[row * 16 ..][0..16], std.mem.nativeToLittle(i128, value));
    }
}

fn copyInt96(node: *Node, column: Column, rows: usize) Error!void {
    const batch = column.batch;
    for (0..rows) |row| {
        const out = node.values[row * 8 ..][0..8];
        if (batch.isNull(column.slot + row)) {
            @memset(out, 0);
            continue;
        }
        const value = try logical.int96ToUnixNanos(batch.value_bytes.items[(column.slot + row) * 12 ..][0..12].*);
        std.mem.writeInt(i64, out, value, .little);
    }
}

/// Narrows the INT32 values of `column` to `T`, which must hold each of them.
/// A null slot holds zero, which narrows to zero, so every slot is converted alike.
fn copyNarrow(comptime T: type, node: *Node, column: Column, rows: usize) Error!void {
    const value_bytes = column.batch.value_bytes.items;
    if (value_bytes.len < (column.slot + rows) * 4) return error.InvalidMetadata;
    const source = value_bytes[column.slot * 4 ..][0 .. rows * 4];
    const out: []T = @as([*]T, @ptrCast(@alignCast(node.values.ptr)))[0..rows];
    if (!narrowInt32(T, out, source)) return error.InvalidArray;
}

/// Narrows the little-endian INT32 values of `source` to `out`, and reports
/// whether every value fits `T`. A value fits when, shifted by the midpoint of
/// a signed `T`'s range, its bits above `T` are zero. Groups of eight values
/// are narrowed and checked as vectors; the remaining values take a scalar loop.
pub fn narrowInt32(comptime T: type, out: []T, source: []const u8) bool {
    const lanes = 8;
    const Words = @Vector(lanes, u32);
    const Unsigned = @Int(.unsigned, @bitSizeOf(T));
    const bias: u32 = if (@typeInfo(T).int.signedness == .signed) 1 << (@bitSizeOf(T) - 1) else 0;
    const bias_words: Words = @splat(bias);
    const shift: Words = @splat(@bitSizeOf(T));
    var outside: Words = @splat(0);
    var i: usize = 0;
    while (i + lanes <= out.len) : (i += lanes) {
        const words: Words = @as(*align(1) const Words, @ptrCast(source[i * 4 ..].ptr)).*;
        const narrow: @Vector(lanes, T) = @bitCast(@as(@Vector(lanes, Unsigned), @truncate(words)));
        out[i..][0..lanes].* = narrow;
        outside |= (words +% bias_words) >> shift;
    }
    var fits = @reduce(.Or, outside) == 0;
    while (i < out.len) : (i += 1) {
        const value: u32 = @bitCast(std.mem.readInt(i32, source[i * 4 ..][0..4], .little));
        const low: Unsigned = @truncate(value);
        out[i] = @bitCast(low);
        fits = fits and (value +% bias) >> @bitSizeOf(T) == 0;
    }
    return fits;
}

/// Appends one record of `node` from the leaf cursors `columns`. Every leaf
/// below `node` advances exactly as far as the record consumes it.
fn visit(columns: []Column, node: *Node) Error!void {
    if (node.first_leaf == node.leaf_end) return appendValidity(node, true);
    const span = columns[node.first_leaf..node.leaf_end];
    const first = &columns[node.first_leaf];
    const definition = try first.definition();
    if (definition < node.definition) {
        if (!node.nullable) return error.InvalidMetadata;
        try appendNull(node);
        for (span) |*column| {
            if (try column.definition() >= node.definition) return error.InvalidMetadata;
            try column.advance();
        }
        return;
    }
    try appendValidity(node, true);
    switch (node.kind) {
        .structure => for (node.children) |child| try visit(columns, child),
        .list, .map => {
            if (definition == node.definition) {
                for (span) |*column| {
                    if (try column.definition() != definition) return error.InvalidMetadata;
                    try column.advance();
                }
            } else while (true) {
                try visit(columns, node.children[0]);
                if (first.entry == first.entry_end or first.batch.rep_levels.items[first.entry] <= node.repetition) break;
            }
            try appendOffset(node, node.children[0].len);
        },
        .primitive => {
            try appendValue(node, first);
            try first.advance();
        },
    }
}

fn appendValidity(node: *Node, valid: bool) Error!void {
    if (node.len >= std.math.maxInt(i32)) return error.OffsetOverflow;
    if (node.len / 8 >= node.validity.len) return error.InvalidMetadata;
    bits.set(node.validity, node.len, valid);
    node.len += 1;
    node.nulls += @intFromBool(!valid);
}

fn appendNull(node: *Node) Error!void {
    try appendValidity(node, false);
    switch (node.kind) {
        .structure => for (node.children) |child| try appendNull(child),
        .list, .map => try appendOffset(node, node.children[0].len),
        .primitive => if (isBool(node)) {
            // The bit stays clear.
        } else if (isByteArray(node)) {
            try appendOffset(node, node.used);
        } else {
            @memset(try takeValues(node, node.width), 0);
        },
    }
}

fn appendOffset(node: *Node, value: usize) Error!void {
    if (node.offsets_used >= node.offsets.len) return error.InvalidMetadata;
    node.offsets[node.offsets_used] = std.math.cast(i32, value) orelse return error.OffsetOverflow;
    node.offsets_used += 1;
}

fn takeValues(node: *Node, count: usize) Error![]u8 {
    const end = std.math.add(usize, node.used, count) catch return error.InvalidMetadata;
    if (end > node.values.len) return error.InvalidMetadata;
    const out = node.values[node.used..end];
    node.used = end;
    return out;
}

/// Appends the value at the slot of `column`, which is the leaf of primitive `node`.
fn appendValue(node: *Node, column: *const Column) Error!void {
    const batch = column.batch;
    const slot = column.slot;
    if (slot >= column.slot_end) return error.InvalidMetadata;
    switch (node.value) {
        .boolean => {
            if ((node.len - 1) / 8 >= node.values.len) return error.InvalidMetadata;
            bits.set(node.values, node.len - 1, batch.boolean(slot));
        },
        .binary, .utf8 => {
            const value = batch.byteArray(slot);
            if (value.len > std.math.maxInt(i32) - node.used) return error.OffsetOverflow;
            @memcpy(try takeValues(node, value.len), value);
            try appendOffset(node, node.used);
        },
        .fixed => {
            const bytes = batch.value_bytes.items[slot * node.width ..][0..node.width];
            @memcpy(try takeValues(node, node.width), bytes);
        },
        .decimal => {
            const out = try takeValues(node, 16);
            const value: i128 = switch (node.physical) {
                .int32 => try decimalAt(.int32, batch, slot),
                .int64 => try decimalAt(.int64, batch, slot),
                else => try decimalAt(.bytes, batch, slot),
            };
            bits.storeAs(i128, out[0..16], std.mem.nativeToLittle(i128, value));
        },
        .int96 => {
            const value = try logical.int96ToUnixNanos(batch.value_bytes.items[slot * 12 ..][0..12].*);
            std.mem.writeInt(i64, (try takeValues(node, 8))[0..8], value, .little);
        },
        .int8 => try appendNarrow(i8, node, batch, slot),
        .uint8 => try appendNarrow(u8, node, batch, slot),
        .int16 => try appendNarrow(i16, node, batch, slot),
        .uint16 => try appendNarrow(u16, node, batch, slot),
        .unknown => return error.InvalidMetadata,
    }
}

fn appendNarrow(comptime T: type, node: *Node, batch: *const batch_mod.ColumnChunk, slot: usize) Error!void {
    const value = std.mem.readInt(i32, batch.value_bytes.items[slot * 4 ..][0..4], .little);
    const narrow = std.math.cast(T, value) orelse return error.InvalidArray;
    std.mem.writeInt(T, (try takeValues(node, @sizeOf(T)))[0..@sizeOf(T)], narrow, .little);
}

// --- Node facts ---

fn isBool(node: *const Node) bool {
    return node.value == .boolean;
}

/// Whether `node` is a byte-array value with offsets and bytes. A dictionary
/// node exports int32 indices instead, so it is not one.
fn isByteArray(node: *const Node) bool {
    return (node.value == .binary or node.value == .utf8) and !node.dictionary;
}

/// Marks each node whose subtree repeats nothing: no node in it has a
/// repetition level. Returns whether `node` is such a node.
fn markFlat(node: *Node) bool {
    var flat = node.repetition == 0;
    for (node.children) |child| {
        if (!markFlat(child)) flat = false;
    }
    node.flat = flat;
    return flat;
}

/// Numbers the leaves whose values an export can adopt, storing each one's
/// position on its node and its leaf index in `list`.
fn markAdoptable(node: *Node, list: []usize, count: *usize) void {
    if (node.kind != .primitive) {
        for (node.children) |child| markAdoptable(child, list, count);
        return;
    }
    if (node.first_leaf == node.leaf_end) return;
    switch (node.value) {
        .boolean, .binary, .utf8, .fixed => {
            node.adopt = count.*;
            list[count.*] = node.first_leaf;
            count.* += 1;
        },
        .decimal, .int96, .int8, .uint8, .int16, .uint16, .unknown => {},
    }
}

/// Entries of `node`: the rows of the root, or the entries of its first leaf.
fn entriesOf(plan: *const Plan, node: *const Node, is_root: bool, rows: usize) usize {
    if (is_root) return rows;
    if (node.first_leaf == node.leaf_end) return 0;
    const column = plan.columns[node.first_leaf];
    return column.entry_end - column.entry;
}

/// Bytes of the byte-array slots that `node`'s leaf covers.
fn valueBytes(plan: *const Plan, node: *const Node) Error!usize {
    if (node.first_leaf == node.leaf_end) return 0;
    const column = plan.columns[node.first_leaf];
    if (column.slot_end == column.slot) return 0;
    const offsets = column.batch.offsets.items;
    if (offsets.len < column.slot_end + 1) return error.InvalidMetadata;
    const start = offsets[column.slot];
    const end = offsets[column.slot_end];
    if (end < start) return error.InvalidMetadata;
    if (end - start > std.math.maxInt(i32)) return error.OffsetOverflow;
    return end - start;
}

fn checkColumn(column: Column) Error!void {
    if (column.entry > column.entry_end or column.entry_end > column.batch.len or column.slot > column.slot_end or column.slot_end > column.batch.value_count) return error.InvalidMetadata;
}

// --- Plan construction ---

/// Numbers the leaves of `node`'s subtree from `next` on, in order.
fn numberLeaves(node: *Node, next: *usize) void {
    node.first_leaf = next.*;
    if (node.kind == .primitive) next.* += 1;
    for (node.children) |child| numberLeaves(child, next);
    node.leaf_end = next.*;
}

/// Drops the children of structs below `node` that have no leaf in `selected`.
fn prune(node: *Node, selected: []const bool) Error!void {
    var kept: usize = 0;
    for (node.children) |child| {
        if (std.mem.indexOfScalar(bool, selected[child.first_leaf..child.leaf_end], true) == null) continue;
        try prune(child, selected);
        node.children[kept] = child;
        kept += 1;
    }
    // Arrow has no map without its keys or its values.
    if (node.kind == .map and node.children[0].children.len != 2) return error.UnsupportedNesting;
    node.children = node.children[0..kept];
}

fn collectLeaves(node: *const Node, columns: []usize, leaves: []*const Node) void {
    if (node.kind == .primitive) {
        if (node.first_leaf != node.leaf_end) {
            columns[node.first_leaf] = node.column;
            leaves[node.first_leaf] = node;
        }
        return;
    }
    for (node.children) |child| collectLeaves(child, columns, leaves);
}

/// Checks that every value of a UTF-8 leaf in `column` is valid UTF-8, in one
/// pass over its bytes. The bytes of the whole range are valid UTF-8, and every
/// value starts at a byte that is not a continuation byte, so each value is a
/// sequence of whole characters.
fn checkUtf8(column: Column) Error!void {
    if (column.slot == column.slot_end) return;
    const batch = column.batch;
    if (batch.offsets.items.len < column.slot_end + 1) return error.InvalidMetadata;
    const offsets = batch.offsets.items[column.slot .. column.slot_end + 1];
    const start = offsets[0];
    const end = offsets[offsets.len - 1];
    if (end < start or batch.bytes.items.len < end) return error.InvalidMetadata;
    const bytes = batch.bytes.items[start..end];
    if (!utf8.isValid(bytes)) return error.InvalidArray;
    for (offsets[1 .. offsets.len - 1]) |offset| {
        const at = offset - start;
        if (at < bytes.len and bytes[at] & 0xc0 == 0x80) return error.InvalidArray;
    }
}

fn parseNode(allocator: std.mem.Allocator, schema: []const metadata.SchemaNode, index: *usize, column: *usize, parent_def: u16, parent_rep: u16, root: bool) Error!*Node {
    if (index.* >= schema.len) return error.InvalidSchema;
    const source = schema[index.*];
    if (std.mem.indexOfScalar(u8, source.name, 0) != null) return error.InvalidArray;
    index.* += 1;
    const nullable = !root and source.repetition == .optional;
    const repeated = !root and source.repetition == .repeated;
    const definition = parent_def + @as(u16, @intFromBool(nullable or repeated));
    const repetition = parent_rep + @as(u16, @intFromBool(repeated));
    const node = try allocator.create(Node);
    node.* = .{ .name = source.name, .format = "", .nullable = nullable, .definition = definition, .repetition = repetition, .first_leaf = column.*, .leaf_end = column.*, .kind = .primitive };
    if (source.isGroup()) {
        const annotation = source.logical_type;
        const list = if (annotation) |a| a == .list else source.converted_type == .list;
        const map = if (annotation) |a| a == .map else source.converted_type == .map;
        node.kind = if (list) .list else if (map) .map else .structure;
        node.format = if (list) "+l" else if (map) "+m" else "+s";
        // An annotation that names a physical meaning reads the group as a struct.
        if (annotation) |value| switch (value) {
            .unrecognized, .variant, .geometry, .geography, .file => {},
            else => if (!list and !map) return error.UnsupportedLogicalType,
        };
        if (list or map) {
            if (source.num_children != 1 or index.* >= schema.len) return error.UnsupportedNesting;
            const wrapper = schema[index.*];
            if (wrapper.repetition != .repeated or !wrapper.isGroup() or wrapper.num_children != (if (map) @as(u32, 2) else 1)) return error.UnsupportedNesting;
            node.children = try allocator.alloc(*Node, 1);
            if (list) {
                index.* += 1;
                node.children[0] = try parseNode(allocator, schema, index, column, definition + 1, repetition + 1, false);
            } else {
                node.children[0] = try parseNode(allocator, schema, index, column, definition, repetition, false);
                if (node.children[0].children[0].nullable) return error.InvalidSchema;
                node.children[0].name = "entries";
                node.children[0].children[0].name = "key";
                node.children[0].children[1].name = "value";
            }
        } else {
            node.children = try allocator.alloc(*Node, source.num_children);
            for (node.children) |*child| child.* = try parseNode(allocator, schema, index, column, definition, repetition, false);
        }
    } else {
        node.column = column.*;
        try primitiveFormat(allocator, source, node);
        column.* += 1;
    }
    node.leaf_end = column.*;
    return node;
}

fn primitiveFormat(allocator: std.mem.Allocator, source: metadata.SchemaNode, node: *Node) Error!void {
    const physical = source.physical_type orelse return error.InvalidSchema;
    node.width = switch (physical) {
        .boolean, .byte_array => 0,
        .int32, .float => 4,
        .int64, .double => 8,
        .int96 => 8,
        .fixed_len_byte_array => std.math.cast(usize, source.type_length orelse return error.InvalidSchema) orelse return error.InvalidSchema,
        else => return error.UnsupportedType,
    };
    node.format = switch (physical) {
        .boolean => "b",
        .int32 => "i",
        .int64 => "l",
        .float => "f",
        .double => "g",
        .int96 => "tsn:",
        .byte_array => "z",
        .fixed_len_byte_array => try std.fmt.allocPrint(allocator, "w:{d}", .{node.width}),
        else => return error.UnsupportedType,
    };
    var annotation = source.logical_type;
    if (annotation == null) if (source.converted_type) |converted| {
        annotation = switch (converted) {
            .utf8 => .string,
            .date => .date,
            .decimal => .{ .decimal = .{ .precision = source.precision orelse return error.InvalidSchema, .scale = source.scale orelse return error.InvalidSchema } },
            .uint_8, .uint_16, .uint_32, .uint_64 => .{ .integer = .{ .bit_width = @as(u8, 8) << @intCast(compat.enumToInt(converted) - compat.enumToInt(metadata.ConvertedType.uint_8)), .signed = false } },
            .int_8, .int_16, .int_32, .int_64 => .{ .integer = .{ .bit_width = @as(u8, 8) << @intCast(compat.enumToInt(converted) - compat.enumToInt(metadata.ConvertedType.int_8)), .signed = true } },
            .time_millis => .{ .time = .{ .unit = .millis, .adjusted_to_utc = true } },
            .time_micros => .{ .time = .{ .unit = .micros, .adjusted_to_utc = true } },
            .timestamp_millis => .{ .timestamp = .{ .unit = .millis, .adjusted_to_utc = true } },
            .timestamp_micros => .{ .timestamp = .{ .unit = .micros, .adjusted_to_utc = true } },
            .@"enum" => .@"enum",
            .json => .json,
            .bson => .bson,
            else => return error.UnsupportedLogicalType,
        };
    };
    if (annotation) |value| switch (value) {
        .string, .@"enum", .json => {
            if (physical != .byte_array) return error.InvalidSchema;
            node.format = "u";
        },
        .bson => {
            if (physical != .byte_array) return error.InvalidSchema;
            node.format = "z";
        },
        .integer => |integer| {
            if (physical != (if (integer.bit_width == 64) metadata.PhysicalType.int64 else .int32)) return error.InvalidSchema;
            node.width = integer.bit_width / 8;
            node.format = switch (integer.bit_width) {
                8 => if (integer.signed) "c" else "C",
                16 => if (integer.signed) "s" else "S",
                32 => if (integer.signed) "i" else "I",
                64 => if (integer.signed) "l" else "L",
                else => return error.InvalidSchema,
            };
        },
        .date => {
            if (physical != .int32) return error.InvalidSchema;
            node.format = "tdD";
        },
        .time => |time| {
            if (physical != (if (time.unit == .millis) metadata.PhysicalType.int32 else .int64)) return error.InvalidSchema;
            node.format = switch (time.unit) {
                .millis => "ttm",
                .micros => "ttu",
                .nanos => "ttn",
            };
        },
        .timestamp => |time| {
            if (physical != .int64) return error.InvalidSchema;
            node.format = try std.fmt.allocPrint(allocator, "ts{c}:{s}", .{ @as(u8, switch (time.unit) {
                .millis => 'm',
                .micros => 'u',
                .nanos => 'n',
            }), if (time.adjusted_to_utc) "UTC" else "" });
        },
        .decimal => |decimal| {
            if (decimal.precision < 1 or decimal.precision > 38 or decimal.scale < 0 or decimal.scale > decimal.precision) return error.UnsupportedLogicalType;
            if (physical != .int32 and physical != .int64 and physical != .byte_array and physical != .fixed_len_byte_array) return error.InvalidSchema;
            node.width = 16;
            node.format = try std.fmt.allocPrint(allocator, "d:{d},{d}", .{ decimal.precision, decimal.scale });
        },
        .float16 => {
            if (physical != .fixed_len_byte_array or node.width != 2) return error.InvalidSchema;
            node.format = "e";
        },
        // A UUID on FIXED_LEN_BYTE_ARRAY(16) is the physical format already chosen.
        // An unrecognized annotation, or a UUID on another type, is ignored. VARIANT,
        // GEOMETRY, GEOGRAPHY, and FILE read their physical type.
        .uuid, .unrecognized, .variant, .geometry, .geography, .file => {},
        .unknown => {
            node.format = "n";
        },
        else => return error.UnsupportedLogicalType,
    };
    node.physical = physical;
    const is_null = if (annotation) |value| value == .unknown else false;
    node.value = if (is_null) .unknown else try valueKind(physical, node.format, node.width);
}

/// The value kind of a primitive, from its physical type, Arrow format, and width.
fn valueKind(physical: metadata.PhysicalType, format: []const u8, width: usize) Error!Value {
    if (physical == .boolean) return .boolean;
    if (std.mem.startsWith(u8, format, "d:")) return .decimal;
    if (physical == .int96) return .int96;
    if (physical == .byte_array) return if (std.mem.eql(u8, format, "u")) .utf8 else .binary;
    if (width == 0) return .binary;
    if (physical == .int32 and width < 4) return switch (format[0]) {
        'c' => .int8,
        'C' => .uint8,
        's' => .int16,
        'S' => .uint16,
        else => error.UnsupportedLogicalType,
    };
    return .fixed;
}

// --- Schema export ---

/// Owns the schema tree of one export. Each exported schema holds one reference.
const SchemaOwner = struct {
    allocator: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    references: usize = 0,

    fn init(allocator: std.mem.Allocator) Error!*SchemaOwner {
        const owner = try allocator.create(SchemaOwner);
        owner.* = .{ .allocator = allocator, .arena = .init(allocator) };
        return owner;
    }

    fn destroy(owner: *SchemaOwner) void {
        const allocator = owner.allocator;
        owner.arena.deinit();
        allocator.destroy(owner);
    }

    fn release(owner: *SchemaOwner) void {
        owner.references -= 1;
        if (owner.references == 0) owner.destroy();
    }
};

fn exportSchemaNode(owner: *SchemaOwner, node: *const Node) Error!arrow.Schema {
    const allocator = owner.arena.allocator();
    const children = try allocator.alloc(*arrow.Schema, node.children.len);
    for (children, node.children) |*child, source| {
        child.* = try allocator.create(arrow.Schema);
        child.*.* = try exportSchemaNode(owner, source);
    }
    owner.references += 1;
    var result: arrow.Schema = .{ .format = (try allocator.dupeSentinel(u8, node.format, 0)).ptr, .name = (try allocator.dupeSentinel(u8, node.name, 0)).ptr, .flags = if (node.nullable) 2 else 0, .n_children = @intCast(children.len), .children = children.ptr, .release = releaseSchema, .private_data = owner };
    if (node.view) result.format = if (node.value == .utf8) "vu" else "vz";
    if (node.dictionary) {
        // The indices are int32, and the values are the field's own type, unordered.
        const values = try allocator.create(arrow.Schema);
        values.* = .{ .format = (try allocator.dupeSentinel(u8, node.format, 0)).ptr, .name = (try allocator.dupeSentinel(u8, "", 0)).ptr, .release = releaseSchema, .private_data = owner };
        owner.references += 1;
        result.format = "i";
        result.dictionary = values;
    }
    return result;
}

fn releaseSchema(schema: *arrow.Schema) callconv(.c) void {
    const owner: *SchemaOwner = @ptrCast(@alignCast(schema.private_data.?));
    arrow.releaseChildren(schema);
    schema.release = null;
    schema.private_data = null;
    owner.release();
}
