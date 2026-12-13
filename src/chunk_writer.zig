//! Makes the column chunks of a file while their rows arrive, in pieces of any size.
//!
//! A `ChunkWriter` holds no rows but those of its open page, as levels and PLAIN bytes, or
//! as indices of its dictionary for strings. The page ends where a limit lets no further row
//! in, so the file does not depend on the pieces, and is then encoded and compressed. It is written
//! when its place in the file is known: after the chunk's dictionary page, which is complete
//! when the dictionary passes its bound or the chunk ends, and after the chunks before its
//! own. Until then it waits in a `PageStore`, which the chunks of the file share.
//!
//! So one row group takes the memory of its compressed pages, and for each column that of an
//! open page and a dictionary, whatever the length of the rows that arrive together.

const std = @import("std");

const batch_mod = @import("batch.zig");
const bits = @import("bits.zig");
const byte_stream_split = @import("encoding/byte_stream_split.zig");
const codec = @import("codec.zig");
const compat = @import("compat.zig");
const crc32 = @import("crc32.zig");
const delta = @import("encoding/delta.zig");
const dict_encoding = @import("encoding/dictionary.zig");
const level_bits = @import("levels.zig");
const metadata = @import("metadata.zig");
const plain_encoding = @import("encoding/plain.zig");
const rle = @import("rle.zig");
const stats_mod = @import("writer_stats.zig");
const stream = @import("stream.zig");
const thrift = @import("thrift.zig");
const WriterOptions = @import("writer.zig").WriterOptions;

const Bound = stats_mod.Bound;
const Bounds = stats_mod.Bounds;
const Builder = dict_encoding.Builder;
const FlatRows = batch_mod.FlatRows;
const NestedRows = batch_mod.NestedRows;
const Order = stats_mod.Order;
const Compact = thrift.Writer;

pub const Error = std.Io.Writer.Error || error{ OutOfMemory, PageTooLarge, MetadataTooLarge, CompressionFailed, UnsupportedCompression };

/// What the trial of a page showed about its column. The chunks of the next row groups go by
/// it, since a trial in each costs much where chunks are short.
const Learned = struct {
    /// How many more chunks go by it before one tries again.
    chunks: u8 = 0,
    /// Whether the chunk did without a dictionary, and the encoding of its pages without one.
    plain: bool = false,
    encoding: ?metadata.Encoding = null,

    const most_chunks = 7;
};

/// How the chunks of one leaf column are written.
pub const Leaf = struct {
    physical_type: metadata.PhysicalType = .boolean,
    /// Bytes of a FIXED_LEN_BYTE_ARRAY value.
    type_length: u32 = 0,
    max_definition_level: u16 = 0,
    max_repetition_level: u16 = 0,
    order: Order = .none,
    /// Whether the values are UTF-8.
    text: bool = false,
    /// The encoding of the pages that are not dictionary encoded, or null if each chunk has
    /// the one that makes it smallest, and whether the first pages have a dictionary.
    encoding: ?metadata.Encoding = .plain,
    dictionary: bool = false,
    /// Whether the dictionary ends when it does not make the chunk smaller.
    weighs: bool = false,
    compression: codec.Compression = .{},
    /// What the chunks of the row groups before showed.
    learned: Learned = .{},

    /// The encoding of a chunk's pages without a dictionary, or null if one of them has to
    /// settle it.
    fn knownEncoding(leaf: Leaf) ?metadata.Encoding {
        return leaf.encoding orelse if (leaf.learned.chunks > 0) leaf.learned.encoding else null;
    }

    /// Whether its rows arrive with levels. Others have a value or a null each.
    pub fn isNested(leaf: Leaf) bool {
        return leaf.max_definition_level > 1 or leaf.max_repetition_level > 0;
    }

    /// Bytes of a value as its rows have it, or null for a byte array.
    fn width(leaf: Leaf) ?usize {
        return if (leaf.physical_type == .boolean) 1 else leaf.physical_type.fixedWidth(leaf.type_length);
    }
};

/// One page of a column, for the OffsetIndex and ColumnIndex.
pub const PageEntry = struct {
    /// Where it begins in the file. While its chunk's pages wait, counted from the first one.
    offset: u64,
    size: u64,
    first_row: u64,
    nulls: u64,
    null_page: bool,
    /// False when the page has values but no bound could be written.
    valid: bool,
    lo: Bound = .{},
    hi: Bound = .{},
    lo_key: u64 = 0,
    hi_key: u64 = 0,
};

pub const Location = struct { offset: u64, length: u64 };

/// A column chunk in the file.
pub const Chunk = struct {
    offset: u64,
    /// Where the first data page starts: after the dictionary page, if any.
    data_offset: u64,
    dictionary_offset: ?u64 = null,
    encodings: metadata.EncodingSet,
    size: u64,
    raw_size: u64,
    values: u64,
    stats: ?stats_mod.ChunkStats,
    first_page: usize,
    page_count: usize,
    column_index: ?Location = null,
    offset_index: ?Location = null,
};

pub const Group = struct { rows: u64, bytes: u64 };

/// The byte lengths of the repetition and definition level sections at the
/// front of a page's payload. v2 headers record them; a v1 page has no use for them.
const Sections = struct { repetition: usize = 0, definition: usize = 0 };

/// A data page before its compression. The first `prefix` bytes are the level sections of a v2
/// page, which stay uncompressed.
const Body = struct { encoding: metadata.Encoding, sections: Sections = .{}, prefix: usize = 0, size: usize = 0 };

/// The compressed forms of the open page that its trial made, and of the dictionary that it
/// begins, so that none is compressed again to be written. They hold until the page is written.
const Kept = struct {
    with: Form = .{},
    without: Form = .{},
    dictionary: Form = .{},

    const Form = struct {
        /// Null when the form is not kept.
        body: ?Body = null,
        stored: std.ArrayList(u8) = .empty,

        /// Pages of long texts are compressed again. To keep them would cost more memory than
        /// the time is worth, and their trials are few.
        const most = 256 * 1024;

        fn keep(form: *Form, allocator: std.mem.Allocator, body: Body, stored: []const u8) error{OutOfMemory}!void {
            form.body = null;
            form.stored.clearRetainingCapacity();
            if (stored.len > most) return;
            try form.stored.ensureTotalCapacityPrecise(allocator, stored.len);
            form.stored.appendSliceAssumeCapacity(stored);
            form.body = body;
        }
    };

    fn deinit(kept: *Kept, allocator: std.mem.Allocator) void {
        kept.with.stored.deinit(allocator);
        kept.without.stored.deinit(allocator);
        kept.dictionary.stored.deinit(allocator);
    }

    fn forget(kept: *Kept) void {
        kept.with.body = null;
        kept.without.body = null;
        kept.dictionary.body = null;
    }
};

/// Finished pages that wait for their place in the file. They lie one behind the other,
/// whichever chunks they are of, in blocks. So they take their own bytes and a part of one
/// block, and none is moved when others arrive. The blocks stay for the next row group, since
/// new memory costs a page fault for every 4 KiB of it.
const PageStore = struct {
    blocks: std.ArrayList(*[block_bytes]u8) = .empty,
    len: usize = 0,
    /// Bytes that others have taken in place of the blocks not in use, less than a block.
    owed: usize = 0,

    const block_bytes = 256 * 1024;

    const Span = struct { at: usize, len: usize };

    fn deinit(store: *PageStore, allocator: std.mem.Allocator) void {
        for (store.blocks.items) |block| allocator.destroy(block);
        store.blocks.deinit(allocator);
    }

    /// Frees blocks that are not in use for `bytes` that a dictionary has grown by. The
    /// dictionaries of a group are largest while its pages are few, so without this they would
    /// take their memory beside that of all pages of the group before.
    fn giveUp(store: *PageStore, allocator: std.mem.Allocator, bytes: usize) void {
        const used = std.math.divCeil(usize, store.len, block_bytes) catch unreachable;
        store.owed += bytes;
        while (store.owed >= block_bytes and store.blocks.items.len > used) {
            allocator.destroy(store.blocks.pop().?);
            store.owed -= block_bytes;
        }
        store.owed %= block_bytes;
    }

    fn append(store: *PageStore, allocator: std.mem.Allocator, bytes: []const u8) error{OutOfMemory}!void {
        var rest = bytes;
        while (rest.len > 0) {
            const at = store.len % block_bytes;
            const index = store.len / block_bytes;
            if (index == store.blocks.items.len) {
                try store.blocks.ensureUnusedCapacity(allocator, 1);
                store.blocks.appendAssumeCapacity(try allocator.create([block_bytes]u8));
            }
            const count = @min(rest.len, block_bytes - at);
            @memcpy(store.blocks.items[index][at..][0..count], rest[0..count]);
            store.len += count;
            rest = rest[count..];
        }
    }

    fn write(store: *const PageStore, sink: *std.Io.Writer, span: Span) std.Io.Writer.Error!void {
        var at = span.at;
        while (at < span.at + span.len) {
            const count = @min(span.at + span.len - at, block_bytes - at % block_bytes);
            try sink.writeAll(store.blocks.items[at / block_bytes][at % block_bytes ..][0..count]);
            at += count;
        }
    }
};

/// What the chunks of a file share: the sink and what went into it, the store, and the
/// buffers that one page is encoded and compressed in.
pub const FileOutput = struct {
    allocator: std.mem.Allocator,
    sink: *std.Io.Writer,
    options: WriterOptions,
    position: u64 = 0,
    groups: std.ArrayList(Group) = .empty,
    chunks: std.ArrayList(Chunk) = .empty,
    /// Pages of the chunks in the file, in file order; a chunk names its range.
    pages: std.ArrayList(PageEntry) = .empty,
    /// Pages with an index entry, in `pages` or in an open chunk.
    indexed_pages: usize = 0,
    /// Bound bytes referenced by page entries and by chunk statistics.
    bound_bytes: std.ArrayList(u8) = .empty,
    store: PageStore = .{},
    payload: std.Io.Writer.Allocating,
    header: std.Io.Writer.Allocating,
    compressed: std.Io.Writer.Allocating,
    kept: Kept = .{},
    encoder: codec.Encoder,
    /// Definition levels of a flat page with nulls, and dictionary indices of a page of numbers.
    levels: std.ArrayList(u8) = .empty,
    indices: std.ArrayList(u32) = .empty,

    /// `leaves` are the columns whose chunks the file will hold.
    pub fn init(allocator: std.mem.Allocator, sink: *std.Io.Writer, options: WriterOptions, leaves: []const Leaf) error{OutOfMemory}!FileOutput {
        const with_snappy = for (leaves) |leaf| {
            if (leaf.compression.codec == .snappy) break true;
        } else false;
        return .{
            .allocator = allocator,
            .sink = sink,
            .options = options,
            .payload = .init(allocator),
            .header = .init(allocator),
            .compressed = .init(allocator),
            // Allocated before all that grows. Between buffers that come and go it would keep
            // the holes that they leave apart.
            .encoder = try .init(allocator, with_snappy),
        };
    }

    pub fn deinit(out: *FileOutput) void {
        const allocator = out.allocator;
        out.groups.deinit(allocator);
        out.chunks.deinit(allocator);
        out.pages.deinit(allocator);
        out.bound_bytes.deinit(allocator);
        out.store.deinit(allocator);
        out.payload.deinit();
        out.header.deinit();
        out.compressed.deinit();
        out.kept.deinit(allocator);
        out.encoder.deinit(allocator);
        out.levels.deinit(allocator);
        out.indices.deinit(allocator);
        out.* = undefined;
    }

    /// Writes `parts` to the sink.
    pub fn write(out: *FileOutput, parts: []const []const u8) Error!void {
        for (parts) |part| {
            out.position = std.math.add(u64, out.position, part.len) catch return error.MetadataTooLarge;
            if (out.position > std.math.maxInt(i64)) return error.MetadataTooLarge;
            try out.sink.writeAll(part);
        }
    }

    /// Makes room for the records of a row group of `leaves` chunks, so that ending it cannot
    /// fail half way.
    pub fn reserveGroup(out: *FileOutput, leaves: usize) Error!void {
        const needed = std.math.add(usize, out.chunks.items.len, leaves) catch return error.MetadataTooLarge;
        const bytes = std.math.mul(usize, needed, @sizeOf(Chunk)) catch return error.MetadataTooLarge;
        if (out.groups.items.len >= out.options.max_row_groups or bytes > out.options.max_footer_bytes) return error.MetadataTooLarge;
        try out.chunks.ensureTotalCapacity(out.allocator, needed);
        try out.groups.ensureUnusedCapacity(out.allocator, 1);
    }

    /// Ends a row group whose `leaves` chunks are in the file.
    pub fn endGroup(out: *FileOutput, rows: u64, leaves: usize) Error!void {
        var bytes: u64 = 0;
        for (out.chunks.items[out.chunks.items.len - leaves ..]) |chunk| bytes = std.math.add(u64, bytes, chunk.raw_size) catch return error.MetadataTooLarge;
        if (bytes > std.math.maxInt(i64)) return error.MetadataTooLarge;
        out.groups.appendAssumeCapacity(.{ .rows = rows, .bytes = bytes });
        out.emptyStore();
    }

    /// Forgets the pages that waited, once they are all in the file. Their memory stays.
    pub fn emptyStore(out: *FileOutput) void {
        out.store.len = 0;
    }

    /// Whether values feed the bounds at all: statistics or a page index use them.
    fn tracksBounds(out: *const FileOutput) bool {
        return out.options.statistics or out.options.page_index;
    }

    /// Whether a page of a repeated leaf holds whole records. An OffsetIndex gives the row
    /// that a page starts with, and a version 2 page counts the rows it holds.
    fn wholeRecords(out: *const FileOutput) bool {
        return out.options.page_index or out.options.page_version == .v2;
    }

    /// The compressed form of a page whose payload is `payload` and then `values`. The first
    /// `prefix` bytes, the level sections of a v2 page, stay uncompressed in front of it.
    fn compress(out: *FileOutput, compression: codec.Compression, payload: []const u8, values: OpenPage.Plain, prefix: usize) Error![]const u8 {
        const body = if (values.len() == 0) payload[prefix..] else (try values.after(out, payload[prefix..]));
        const bound = codec.Encoder.maxCompressedSize(compression.codec, body.len);
        try out.compressed.ensureTotalCapacityPrecise(prefix + bound);
        out.compressed.clearRetainingCapacity();
        // `after` may have moved the payload.
        if (prefix > 0) try out.compressed.writer.writeAll(out.payload.written()[0..prefix]);
        const room = try out.compressed.writer.writableSliceGreedy(bound);
        const size = out.encoder.compress(compression, body, room[0..bound]) catch |err| return switch (err) {
            error.OutputTooSmall => error.PageTooLarge,
            else => |other| other,
        };
        out.compressed.writer.end = prefix + size;
        return out.compressed.written();
    }

    /// The fields of a page header other than its sizes and checksum.
    const PageShape = struct { entries: usize, rows: u64 = 0, nulls: u64 = 0, encoding: metadata.Encoding = .plain, sections: Sections = .{}, compressed: bool = false };

    /// Serializes the header of a page stored as `stored`, whose payload has `uncompressed`
    /// bytes. A data page is a v2 page when the options ask for it; a dictionary page is
    /// always v1.
    fn pageHeader(out: *FileOutput, kind: enum { data, dictionary }, shape: PageShape, uncompressed: usize, stored: [2][]const u8) Error![]const u8 {
        try out.header.ensureTotalCapacityPrecise(128);
        out.header.clearRetainingCapacity();
        var compact: Compact = .{ .out = &out.header.writer };
        const v2 = kind == .data and out.options.page_version == .v2;
        try compact.integer(1, switch (kind) {
            .dictionary => 2,
            .data => if (v2) 3 else 0,
        });
        try compact.integer(2, try pageSize(uncompressed));
        try compact.integer(3, try pageSize(stored[0].len + stored[1].len));
        if (out.options.checksums) try compact.integer(4, @as(i32, @bitCast(crc32.update(crc32.hash(stored[0]), stored[1]))));
        switch (kind) {
            .data => if (v2) {
                try compact.field(8, 12);
                try compact.integer(1, try pageSize(shape.entries));
                try compact.integer(2, try pageSize(shape.nulls));
                try compact.integer(3, try pageSize(shape.rows));
                try compact.integer(4, compat.enumToInt(shape.encoding));
                try compact.integer(5, try pageSize(shape.sections.definition));
                try compact.integer(6, try pageSize(shape.sections.repetition));
                try compact.field(7, if (shape.compressed) 1 else 2);
                try compact.stop();
            } else {
                try compact.field(5, 12);
                try compact.integer(1, try pageSize(shape.entries));
                try compact.integer(2, compat.enumToInt(shape.encoding));
                try compact.integer(3, 3);
                try compact.integer(4, 3);
                try compact.stop();
            },
            .dictionary => {
                try compact.field(7, 12);
                try compact.integer(1, try pageSize(shape.entries));
                try compact.integer(2, compat.enumToInt(metadata.Encoding.plain));
                try compact.stop();
            },
        }
        try compact.stop();
        return out.header.written();
    }

    /// Stores the bound of a finished page or column in the writer's order. A
    /// column with no order has no bounds.
    fn storeBoundOf(out: *FileOutput, leaf: Leaf, bounds: *const Bounds, is_max: bool) Error!?Bound {
        switch (leaf.order) {
            .none => return null,
            .bytes, .decimal_bytes => {
                const value = if (is_max) bounds.hi_bytes.items else bounds.lo_bytes.items;
                // A bound is a value of the column's type, which may have a fixed length. The
                // prefix of a decimal is another number.
                if (leaf.order == .bytes and leaf.physical_type == .byte_array) if (out.options.truncate_bounds) |limit| if (value.len > limit) {
                    var raised: [4]u8 = undefined;
                    if (stats_mod.shorten(value, limit, leaf.text, is_max, &raised)) |parts| return out.storeBound(parts, false);
                };
                return out.storeBound(.{ value, &.{} }, true);
            },
            .signed, .unsigned, .ieee => {
                var buffer: [8]u8 = undefined;
                return out.storeBound(.{ stats_mod.encodeKey(leaf.physical_type, leaf.order, stats_mod.boundKey(bounds, is_max), &buffer), &.{} }, true);
            },
        }
    }

    /// Appends a bound in two parts to `bound_bytes`. Returns null when it has more than
    /// `max_bound_bytes`.
    fn storeBound(out: *FileOutput, parts: [2][]const u8, exact: bool) Error!?Bound {
        const start = out.bound_bytes.items.len;
        const len = parts[0].len + parts[1].len;
        if (len > out.options.max_bound_bytes) return null;
        for (parts) |part| try out.bound_bytes.appendSlice(out.allocator, part);
        return .{ .start = start, .len = len, .exact = exact };
    }
};

/// The page that the next rows of a chunk go to.
const OpenPage = struct {
    /// Level entries, which are the rows of a flat leaf; the rows that begin in the page; and
    /// the entries that hold a value.
    entries: usize = 0,
    rows: usize = 0,
    values: usize = 0,
    /// The bytes it counts for against `max_page_bytes`.
    cost: usize = 0,
    bounds: Bounds = .{},
    /// A bit for each row of a nullable flat leaf, set when the row holds a value.
    validity: std.ArrayList(u8) = .empty,
    /// The levels of a nested leaf. The depth that a schema may have keeps them in a byte.
    definition: std.ArrayList(u8) = .empty,
    repetition: std.ArrayList(u8) = .empty,
    /// The values: byte arrays as indices of the dictionary, if the page takes any, and
    /// others as PLAIN bytes. Values of one width are looked up when the page ends, all
    /// together, since a large dictionary is out of the cache each time the chunk is back.
    indices: std.ArrayList(u32) = .empty,
    plain: Plain = .{},

    /// PLAIN bytes behind a few that are free, so that short level sections fit before them
    /// and the two can be compressed as one.
    const Plain = struct {
        list: std.ArrayList(u8) = .empty,

        const front = 64;

        fn len(plain: Plain) usize {
            return plain.list.items.len -| front;
        }

        fn bytes(plain: Plain) []const u8 {
            return if (plain.list.items.len == 0) &.{} else plain.list.items[front..];
        }

        /// Room for `count` more bytes. A list that has to grow grows to `most` bytes at most,
        /// unless it needs more.
        fn add(plain: *Plain, allocator: std.mem.Allocator, count: usize, most: usize) error{OutOfMemory}![]u8 {
            if (plain.list.items.len == 0) {
                try grow(u8, &plain.list, allocator, front + count, front + most);
                plain.list.items.len = front;
            } else try grow(u8, &plain.list, allocator, plain.list.items.len + count, front + most);
            return plain.list.addManyAsSliceAssumeCapacity(count);
        }

        /// `head` and the bytes after it, as one.
        fn after(plain: Plain, out: *FileOutput, head: []const u8) Error![]const u8 {
            if (head.len <= front) {
                @memcpy(plain.list.items[front - head.len ..][0..head.len], head);
                return plain.list.items[front - head.len ..];
            }
            // `head` is the end of the payload.
            const start = out.payload.written().len - head.len;
            try out.payload.ensureUnusedCapacity(plain.len());
            try out.payload.writer.writeAll(plain.bytes());
            return out.payload.written()[start..];
        }
    };

    fn deinit(page: *OpenPage, allocator: std.mem.Allocator) void {
        page.bounds.deinit(allocator);
        page.validity.deinit(allocator);
        page.definition.deinit(allocator);
        page.repetition.deinit(allocator);
        page.indices.deinit(allocator);
        page.plain.list.deinit(allocator);
    }

    /// Empties the page and keeps its buffers.
    fn clear(page: *OpenPage, leaf: Leaf) void {
        page.entries = 0;
        page.rows = 0;
        page.values = 0;
        // The length prefixes of two level sections, or of one with a byte more.
        page.cost = if (leaf.isNested()) 8 else if (leaf.max_definition_level > 0) 9 else 0;
        page.bounds.reset();
        page.validity.clearRetainingCapacity();
        page.definition.clearRetainingCapacity();
        page.repetition.clearRetainingCapacity();
        page.indices.clearRetainingCapacity();
        page.plain.list.clearRetainingCapacity();
    }
};

/// Gives `list` room for `needed` items: exactly that when it holds none yet, and twice as
/// much when it goes on, but not past `most` items, which is all that a page usually holds.
fn grow(comptime T: type, list: *std.ArrayList(T), allocator: std.mem.Allocator, needed: usize, most: usize) error{OutOfMemory}!void {
    if (needed <= list.capacity) return;
    return list.ensureTotalCapacityPrecise(allocator, if (list.items.len == 0) needed else @max(needed, @min(2 * needed, most)));
}

/// Rows, or entries of a nested leaf, that an open page takes, and what they add to it.
const Fit = struct {
    entries: usize = 0,
    rows: usize = 0,
    values: usize = 0,
    /// The PLAIN bytes of its values.
    plain: usize = 0,
    cost: usize = 0,
    /// They end the page, since it takes nothing more.
    last: bool = false,
};

pub const ChunkWriter = struct {
    leaf: Leaf = .{},
    /// Rows and level entries added, and the rows of its finished pages.
    rows: u64 = 0,
    values: u64 = 0,
    paged_rows: u64 = 0,
    /// Its finished pages with their headers, before compression.
    raw: u64 = 0,
    encodings: metadata.EncodingSet = .{},
    /// The encoding of the pages without indices, or null while no page has settled it.
    encoding: ?metadata.Encoding = .plain,
    bounds: Bounds = .{},
    pages: std.ArrayList(PageEntry) = .empty,
    page: OpenPage = .{},
    dictionary: Builder = .{},
    /// What the dictionary held when the store last made room for it.
    dictionary_bytes: usize = 0,
    /// Whether the open page takes indices: the type is eligible and the dictionary within
    /// its bound.
    indexed: bool = false,
    /// Whether the dictionary was clearly worth it when it was weighed last, and if not, the
    /// entries that the chunk has when it is weighed again.
    clear: bool = false,
    weigh_at: u64 = 0,
    /// Whether a page of the chunk was tried, and whether the dictionary was dropped then.
    tried: bool = false,
    dropped: bool = false,
    /// The rows that the chunk is likely to get, or 0 when nothing is known of them.
    likely_rows: u64 = 0,
    /// Where finished pages go. They wait while the dictionary may still grow, and while the
    /// chunks before this one are not in the file. `offset` is the chunk's place once known.
    waits: bool = false,
    offset: ?u64 = null,
    data_offset: u64 = 0,
    has_dictionary: bool = false,
    waiting: std.ArrayList(PageStore.Span) = .empty,
    waiting_bytes: u64 = 0,
    /// The dictionary page of a chunk whose dictionary ended before its place was known.
    waiting_dictionary: ?PageStore.Span = null,

    pub fn deinit(chunk: *ChunkWriter, allocator: std.mem.Allocator) void {
        chunk.bounds.deinit(allocator);
        chunk.pages.deinit(allocator);
        chunk.page.deinit(allocator);
        chunk.dictionary.deinit(allocator);
        chunk.waiting.deinit(allocator);
        chunk.* = undefined;
    }

    /// Frees the buffers that hold values, unless they are small: the next row group would
    /// only allocate them again.
    fn release(chunk: *ChunkWriter, allocator: std.mem.Allocator) void {
        const page = &chunk.page;
        if (page.plain.list.capacity + 4 * page.indices.capacity + chunk.dictionary.heldBytes() <= 16 * 1024) return;
        chunk.page.deinit(allocator);
        chunk.page = .{};
        chunk.freeDictionary(allocator);
    }

    fn freeDictionary(chunk: *ChunkWriter, allocator: std.mem.Allocator) void {
        chunk.dictionary.deinit(allocator);
        chunk.dictionary = .{};
        chunk.dictionary_bytes = 0;
    }

    /// Lets the store make room for what the dictionary has grown by.
    fn settle(chunk: *ChunkWriter, out: *FileOutput) void {
        const held = chunk.dictionary.heldBytes();
        if (held > chunk.dictionary_bytes) out.store.giveUp(out.allocator, held - chunk.dictionary_bytes);
        chunk.dictionary_bytes = held;
    }

    /// Starts an empty chunk of `leaf`, keeping the buffers. Its place in the file is known
    /// when it is `next` to be written. It is likely to get as many as `rows`, if not 0.
    pub fn begin(chunk: *ChunkWriter, out: *const FileOutput, leaf: Leaf, next: bool, rows: u64) void {
        std.debug.assert(leaf.max_definition_level <= std.math.maxInt(u8) and leaf.max_repetition_level <= std.math.maxInt(u8));
        chunk.leaf = leaf;
        chunk.rows = 0;
        chunk.values = 0;
        chunk.paged_rows = 0;
        chunk.raw = 0;
        chunk.encodings = .{};
        chunk.encodings.add(.plain);
        chunk.encodings.add(.rle);
        chunk.encoding = leaf.knownEncoding();
        chunk.bounds.reset();
        chunk.pages.clearRetainingCapacity();
        chunk.page.clear(leaf);
        chunk.dictionary.reset(leaf.physical_type == .byte_array, leaf.width() orelse 0);
        const learned = leaf.learned;
        chunk.indexed = leaf.dictionary and !(leaf.weighs and learned.chunks > 0 and learned.plain);
        chunk.clear = learned.chunks > 0;
        chunk.weigh_at = 0;
        chunk.tried = false;
        chunk.dropped = false;
        chunk.likely_rows = rows;
        chunk.waits = chunk.indexed or !next;
        chunk.offset = if (next) out.position else null;
        chunk.data_offset = out.position;
        chunk.has_dictionary = false;
        chunk.waiting.clearRetainingCapacity();
        chunk.waiting_bytes = 0;
        chunk.waiting_dictionary = null;
    }

    /// Adds rows of a flat leaf.
    pub fn addRows(chunk: *ChunkWriter, out: *FileOutput, rows: FlatRows) Error!void {
        std.debug.assert(!chunk.leaf.isNested());
        var at: usize = 0;
        while (at < rows.len) {
            const fit = chunk.fitRows(out, rows, at);
            if (fit.rows > 0) {
                try chunk.putRows(out, rows.part(chunk.leaf.width() orelse 0, at, fit.rows));
                chunk.count(fit);
                at += fit.rows;
            } else if (chunk.page.entries == 0) return error.PageTooLarge;
            if (fit.last or chunk.passesBound(out)) try chunk.endPage(out);
        }
    }

    /// Adds the rows of a view of a flat leaf. Those of a dictionary view become values first.
    pub fn addView(chunk: *ChunkWriter, out: *FileOutput, view: stream.ColumnView) Error!void {
        if (!view.batch.dictionary) return chunk.addRows(out, .of(view.batch, view.offset, view.len));
        var at: usize = 0;
        while (at < view.len) {
            const some: stream.ColumnView = .{ .batch = view.batch, .offset = view.offset + at, .len = @min(4096, view.len - at) };
            var values = some.copy(out.allocator) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                error.UnsupportedPhysicalType => unreachable,
            };
            defer values.deinit(out.allocator);
            try chunk.addRows(out, .of(&values, 0, some.len));
            at += some.len;
        }
    }

    /// Adds whole records of a nested leaf. A page of a repeated leaf holds whole records when
    /// `FileOutput.wholeRecords` says so, and a record that is larger than the page limits has
    /// a page of its own. Otherwise the limits may split a record.
    pub fn addRecords(chunk: *ChunkWriter, out: *FileOutput, records: NestedRows) Error!void {
        std.debug.assert(chunk.leaf.isNested());
        var from: Fit = .{};
        while (from.entries < records.definition.len) {
            const fit = try chunk.fitRecords(out, records, from);
            if (fit.entries > 0) {
                try chunk.putRecords(out, records, from, fit);
                chunk.count(fit);
                from.entries += fit.entries;
                from.rows += fit.rows;
                from.values += fit.values;
                from.plain += fit.plain;
            } else if (chunk.page.entries == 0) return error.PageTooLarge;
            if (fit.last or chunk.passesBound(out)) try chunk.endPage(out);
        }
    }

    fn count(chunk: *ChunkWriter, fit: Fit) void {
        const page = &chunk.page;
        page.entries += fit.entries;
        page.rows += fit.rows;
        page.values += fit.values;
        page.cost += fit.cost;
        chunk.rows += fit.rows;
        chunk.values += fit.entries;
    }

    /// Whether the dictionary is past its bound. The open page is then the last with indices.
    /// Byte arrays pass it by one row at most, since no more are added at a time than surely
    /// fit, and numbers, which are added when their page ends, by one page.
    fn passesBound(chunk: *const ChunkWriter, out: *const FileOutput) bool {
        return chunk.indexed and chunk.dictionary.bytes() > out.options.max_dictionary_page_bytes;
    }

    /// The PLAIN bytes that may be added to the open page at a time.
    fn dictionaryRoom(chunk: *const ChunkWriter, out: *const FileOutput) usize {
        if (!chunk.indexed or chunk.leaf.width() != null) return std.math.maxInt(usize);
        return out.options.max_dictionary_page_bytes -| chunk.dictionary.bytes();
    }

    /// The least that a value counts for in the open page: a dictionary index takes up to four
    /// bytes, more than a narrow value.
    fn leastWidth(chunk: *const ChunkWriter) usize {
        return if (chunk.indexed) 4 else 0;
    }

    // --- Rows of a flat leaf ---

    /// The rows from `from` on that the open page takes. A nullable row counts one byte for
    /// its level, and a null as much as the smallest value.
    fn fitRows(chunk: *const ChunkWriter, out: *const FileOutput, rows: FlatRows, from: usize) Fit {
        const free = out.options.max_page_rows - chunk.page.entries;
        var fit = chunk.costOf(rows, from, @min(rows.len - from, free));
        const added = chunk.dictionaryRoom(out);
        if (fit.plain > added) fit = chunk.halve(rows, from, fit.rows, .plain, added);
        // One row may pass the dictionary's bound.
        if (fit.rows == 0) fit = chunk.costOf(rows, from, 1);
        const room = out.options.max_page_bytes -| chunk.page.cost;
        fit.last = fit.rows == free;
        if (fit.cost > room) {
            fit = chunk.halve(rows, from, fit.rows, .cost, room);
            fit.last = true;
        }
        return fit;
    }

    /// As many of the `over` rows from `from` on, which are too many, as `limit` allows by
    /// what they cost or by their PLAIN bytes. Both rise with the rows, so halving finds them.
    fn halve(chunk: *const ChunkWriter, rows: FlatRows, from: usize, over: usize, comptime by: enum { cost, plain }, limit: usize) Fit {
        var fit: Fit = .{};
        var most = over;
        while (most - fit.rows > 1) {
            const middle = chunk.costOf(rows, from, fit.rows + (most - fit.rows) / 2);
            if (@field(middle, @tagName(by)) <= limit) fit = middle else most = middle.rows;
        }
        return fit;
    }

    fn costOf(chunk: *const ChunkWriter, rows: FlatRows, from: usize, len: usize) Fit {
        const nulls = if (rows.nulls == 0) 0 else len - bits.count(rows.validity, rows.validity_start + from, len);
        const present = len - nulls;
        const level: usize = @intFromBool(chunk.leaf.max_definition_level > 0);
        const least = chunk.leastWidth();
        const plain, const values = switch (rows.values) {
            .fixed, .boolean => .{ present *| chunk.leaf.width().?, present *| @max(chunk.leaf.width().?, least) },
            .bytes => |run| @as([2]usize, @splat(4 * present + (run.offsets[from + len] - run.offsets[from] - rows.nullBytes(from, len, nulls)))),
        };
        return .{ .entries = len, .rows = len, .values = present, .plain = plain, .cost = values +| present * level + nulls * (least + level) };
    }

    fn putRows(chunk: *ChunkWriter, out: *FileOutput, rows: FlatRows) Error!void {
        const page = &chunk.page;
        const allocator = out.allocator;
        const present = rows.len - rows.nulls;
        if (chunk.leaf.max_definition_level > 0) {
            const bytes = (page.entries + rows.len + 7) / 8;
            const known = page.validity.items.len;
            try grow(u8, &page.validity, allocator, bytes, (out.options.max_page_rows +| 7) / 8);
            page.validity.items.len = bytes;
            @memset(page.validity.items[known..], 0);
            if (rows.nulls == 0) bits.fill(page.validity.items, page.entries, rows.len, true) else bits.copy(page.validity.items, page.entries, rows.validity, rows.validity_start, rows.len);
            page.bounds.nulls += rows.nulls;
        }
        if (present == 0) return;
        switch (rows.values) {
            .boolean => |run| try chunk.putBooleans(out, rows, run.bitmap, run.start),
            .fixed => |slots| {
                const width = chunk.leaf.width().?;
                const values = try page.plain.add(allocator, present * width, chunk.mostPlain(out));
                if (rows.nulls == 0) @memcpy(values, slots) else packPresent(values, slots, width, rows.validity, rows.validity_start, rows.len);
            },
            .bytes => |run| {
                var held: Held = .{ .indices = &page.indices };
                const total = run.offsets[rows.len] - run.offsets[0] - rows.nullBytes(0, rows.len, rows.nulls);
                const values: []u8 = if (chunk.indexed) &.{} else try page.plain.add(allocator, 4 * present + total, chunk.mostPlain(out));
                var at: usize = 0;
                for (0..rows.len) |i| {
                    if (rows.isNull(i)) continue;
                    const value = run.data[run.offsets[i]..run.offsets[i + 1]];
                    if (chunk.indexed) {
                        try held.add(chunk, out, value);
                        continue;
                    }
                    if (value.len > std.math.maxInt(i32)) return error.PageTooLarge;
                    std.mem.writeInt(u32, values[at..][0..4], @intCast(value.len), .little);
                    plain_encoding.copyBytes(values[at + 4 ..][0..value.len], value);
                    at += 4 + value.len;
                    try chunk.observe(out, value);
                }
                try held.flush(chunk, out);
                chunk.settle(out);
            },
        }
    }

    /// Adds the values of the rows that are not null to the open page's bits.
    fn putBooleans(chunk: *ChunkWriter, out: *FileOutput, rows: FlatRows, bitmap: []const u8, start: usize) Error!void {
        const page = &chunk.page;
        const before = page.values;
        const present = rows.len - rows.nulls;
        const packed_bits = try chunk.moreBits(out, present);
        if (rows.nulls == 0) {
            bits.copy(packed_bits, before, bitmap, start, present);
        } else {
            var to = before;
            var at: usize = 0;
            while (at < rows.len) : (at += 64) {
                var marked = bits.load64(rows.validity, rows.validity_start + at);
                if (rows.len - at < 64) marked &= (@as(u64, 1) << @intCast(rows.len - at)) - 1;
                const word = bits.load64(bitmap, start + at);
                var kept: u64 = 0;
                var taken: u7 = 0;
                while (marked != 0) : (marked &= marked - 1) {
                    kept |= (word >> @intCast(@ctz(marked)) & 1) << @intCast(taken);
                    taken += 1;
                }
                bits.store(packed_bits, to, kept, taken);
                to += taken;
            }
        }
        page.bounds.addBooleans(bits.count(packed_bits, before, present), present);
    }

    /// The open page's bits with room for `more`, which are zero.
    fn moreBits(chunk: *ChunkWriter, out: *FileOutput, more: usize) Error![]u8 {
        const plain = &chunk.page.plain;
        const bytes = (chunk.page.values + more + 7) / 8;
        @memset(try plain.add(out.allocator, bytes - plain.len(), (out.options.max_page_rows +| 7) / 8), 0);
        return plain.list.items[OpenPage.Plain.front..];
    }

    // --- Records of a nested leaf ---

    /// The entries from `from` on that the open page takes. An entry counts six bytes for its
    /// levels, beside its value.
    fn fitRecords(chunk: *const ChunkWriter, out: *const FileOutput, records: NestedRows, from: Fit) Error!Fit {
        const free = out.options.max_page_rows - chunk.page.entries;
        const rest = records.definition.len - from.entries;
        const added = chunk.dictionaryRoom(out);
        const most = @min(rest, free, if (records.plain.len - from.plain <= added) rest else chunk.recordsWithin(records, from, added));
        const room = out.options.max_page_bytes -| chunk.page.cost;
        var fit = chunk.reach(records, from, most);
        if (fit.cost > room) fit = chunk.reach(records, from, chunk.entriesWithin(records, from, most, room));
        if (fit.entries < rest and chunk.leaf.max_repetition_level > 0 and out.wholeRecords()) {
            const levels = records.repetition[from.entries..];
            if (fit.entries > 0 and levels[fit.entries] != 0) {
                // The limit falls inside a record, which goes to the next page, or gets one of
                // its own if it is the first in this one.
                const start = std.mem.lastIndexOfScalar(u16, levels[0..fit.entries], 0) orelse 0;
                if (start > 0 or chunk.page.entries > 0) {
                    fit = chunk.reach(records, from, start);
                } else {
                    fit = chunk.reach(records, from, std.mem.indexOfScalarPos(u16, levels, fit.entries, 0) orelse levels.len);
                    if (chunk.widestValue(records, from, fit) +| 6 > out.options.max_page_bytes -| chunk.page.cost) return error.PageTooLarge;
                }
                fit.last = true;
                return fit;
            }
        }
        fit.last = fit.entries < most or most == free;
        return fit;
    }

    /// The entries of the next records whose byte arrays have `added` PLAIN bytes together, or
    /// of one record that has more.
    fn recordsWithin(chunk: *const ChunkWriter, records: NestedRows, from: Fit, added: usize) usize {
        const repeats = chunk.leaf.max_repetition_level > 0;
        var plain: usize = 0;
        var whole: usize = 0;
        for (records.definition[from.entries..], 0..) |level, i| {
            if (!repeats or records.repetition[from.entries + i] == 0) whole = i;
            if (level != chunk.leaf.max_definition_level) continue;
            plain += 4 + @as(usize, std.mem.readInt(u32, records.plain[from.plain + plain ..][0..4], .little));
            if (plain <= added) continue;
            if (whole > 0) return whole;
            return if (repeats) (std.mem.indexOfScalarPos(u16, records.repetition, from.entries + i + 1, 0) orelse records.repetition.len) - from.entries else i + 1;
        }
        return records.definition.len - from.entries;
    }

    /// What the next `len` entries hold, and what they count for.
    fn reach(chunk: *const ChunkWriter, records: NestedRows, from: Fit, len: usize) Fit {
        const leaf = chunk.leaf;
        const all = len == records.definition.len - from.entries;
        const values = if (all) records.values - from.values else level_bits.countAtLeast(records.definition[from.entries..][0..len], leaf.max_definition_level);
        var plain: usize = if (all) records.plain.len - from.plain else 0;
        var cost = 6 * len;
        if (leaf.width()) |width| {
            plain = values * width;
            cost += values * @max(width, chunk.leastWidth());
        } else {
            if (!all) for (0..values) |_| {
                plain += 4 + @as(usize, std.mem.readInt(u32, records.plain[from.plain + plain ..][0..4], .little));
            };
            cost += plain;
        }
        const rows = if (all) records.rows - from.rows else if (leaf.max_repetition_level > 0) level_bits.countZero(records.repetition[from.entries..][0..len]) else len;
        return .{ .entries = len, .rows = rows, .values = values, .plain = plain, .cost = cost };
    }

    /// How many of the next `most` entries count for `room` bytes or less.
    fn entriesWithin(chunk: *const ChunkWriter, records: NestedRows, from: Fit, most: usize, room: usize) usize {
        const width = chunk.leaf.width();
        const least = chunk.leastWidth();
        var plain = from.plain;
        var cost: usize = 0;
        for (records.definition[from.entries..][0..most], 0..) |level, i| {
            cost += 6;
            if (level == chunk.leaf.max_definition_level) {
                const bytes = width orelse 4 + @as(usize, std.mem.readInt(u32, records.plain[plain..][0..4], .little));
                plain += bytes;
                cost += @max(bytes, least);
            }
            if (cost > room) return i;
        }
        return most;
    }

    /// What the largest value of `fit` counts for.
    fn widestValue(chunk: *const ChunkWriter, records: NestedRows, from: Fit, fit: Fit) usize {
        if (chunk.leaf.width()) |width| return @max(width, chunk.leastWidth());
        var widest: usize = 0;
        var at = from.plain;
        for (0..fit.values) |_| {
            const bytes = 4 + @as(usize, std.mem.readInt(u32, records.plain[at..][0..4], .little));
            widest = @max(widest, bytes);
            at += bytes;
        }
        return widest;
    }

    fn putRecords(chunk: *ChunkWriter, out: *FileOutput, records: NestedRows, from: Fit, fit: Fit) Error!void {
        const page = &chunk.page;
        const allocator = out.allocator;
        const most = out.options.max_page_rows;
        for ([_]*std.ArrayList(u8){ &page.definition, &page.repetition }, [_][]const u16{ records.definition, records.repetition }) |list, levels| {
            if (levels.len == 0) continue;
            try grow(u8, list, allocator, list.items.len + fit.entries, most);
            level_bits.narrow(list.addManyAsSliceAssumeCapacity(fit.entries), levels[from.entries..][0..fit.entries]);
        }
        page.bounds.nulls += fit.entries - fit.values;
        if (fit.values == 0) return;
        const run = records.plain[from.plain..][0..fit.plain];
        if (chunk.leaf.physical_type == .boolean) {
            const packed_bits = try chunk.moreBits(out, run.len);
            var ones: usize = 0;
            for (run, page.values..) |value, i| {
                ones += value;
                packed_bits[i / 8] |= value << @intCast(i % 8);
            }
            return page.bounds.addBooleans(ones, run.len);
        }
        const fixed = chunk.leaf.width() != null;
        if (fixed or !chunk.indexed) @memcpy(try page.plain.add(allocator, run.len, chunk.mostPlain(out)), run);
        if (fixed or (!chunk.indexed and chunk.leaf.order == .none)) return;
        var held: Held = .{ .indices = &page.indices };
        var at: usize = 0;
        while (at < run.len) {
            const value = run[at + 4 ..][0..std.mem.readInt(u32, run[at..][0..4], .little)];
            if (chunk.indexed) try held.add(chunk, out, value) else try chunk.observe(out, value);
            at += 4 + value.len;
        }
        try held.flush(chunk, out);
        chunk.settle(out);
    }

    // --- Values ---

    /// The most PLAIN bytes that an open page can hold, unless it holds one long record.
    fn mostPlain(chunk: *const ChunkWriter, out: *const FileOutput) usize {
        const width = chunk.leaf.width() orelse return out.options.max_page_bytes;
        return @min(out.options.max_page_bytes, out.options.max_page_rows *| width);
    }

    /// The dictionary indices of the open page's values. Values of one width are first added
    /// to the bounds, and to the dictionary if the page takes indices, and stay in the page as
    /// PLAIN bytes. The result is valid until the next page of the file.
    fn takeIndices(chunk: *ChunkWriter, out: *FileOutput) Error![]const u32 {
        const page = &chunk.page;
        const width = chunk.leaf.width() orelse return page.indices.items;
        if (page.values == 0 or chunk.leaf.physical_type == .boolean) return &.{};
        const run = page.plain.bytes();
        out.indices.clearRetainingCapacity();
        if (chunk.indexed and !chunk.dictionary.isShort()) {
            var held: Held = .{ .indices = &out.indices };
            var at: usize = 0;
            while (at < run.len) : (at += width) try held.add(chunk, out, run[at..][0..width]);
            try held.flush(chunk, out);
        } else {
            try chunk.observeRun(out, run);
            if (!chunk.indexed) return &.{};
            try grow(u32, &out.indices, out.allocator, page.values, page.values);
            try chunk.dictionary.addShort(out.allocator, run, out.indices.addManyAsSliceAssumeCapacity(page.values));
        }
        chunk.settle(out);
        return out.indices.items;
    }

    /// Values that are not short, on their way into the dictionary a block at a time. Their
    /// indices go to `indices`.
    const Held = struct {
        indices: *std.ArrayList(u32),
        values: [Builder.block][]const u8 = undefined,
        len: usize = 0,

        inline fn add(held: *Held, chunk: *ChunkWriter, out: *FileOutput, value: []const u8) Error!void {
            held.values[held.len] = value;
            held.len += 1;
            if (held.len == held.values.len) try held.flush(chunk, out);
        }

        fn flush(held: *Held, chunk: *ChunkWriter, out: *FileOutput) Error!void {
            if (held.len == 0) return;
            const values = held.values[0..held.len];
            held.len = 0;
            const page = &chunk.page;
            const order = chunk.leaf.order;
            var found: [Builder.block]Builder.Found = undefined;
            try chunk.dictionary.find(out.allocator, values, found[0..values.len]);
            try grow(u32, held.indices, out.allocator, held.indices.items.len + values.len, out.options.max_page_rows);
            const indices = held.indices.addManyAsSliceAssumeCapacity(values.len);
            const counts = out.tracksBounds() and (order == .bytes or order == .decimal_bytes);
            for (values, found[0..values.len], indices) |value, one, *index| {
                index.* = one.index;
                // A value that the page holds already moves no bound; it only counts.
                if (one.on_page and counts) page.bounds.count += 1 else try chunk.observe(out, value);
            }
        }
    };

    /// Adds one value to the open page's bounds. A byte array comes without its length.
    inline fn observe(chunk: *ChunkWriter, out: *const FileOutput, value: []const u8) Error!void {
        if (!out.tracksBounds()) return;
        const bounds = &chunk.page.bounds;
        switch (chunk.leaf.order) {
            .none => {},
            .bytes, .decimal_bytes => |order| try bounds.addBytes(out.allocator, order, value),
            .ieee => {
                const width = stats_mod.floatWidth(chunk.leaf.physical_type).?;
                const raw = stats_mod.floatBits(chunk.leaf.physical_type, value);
                const key = stats_mod.totalKey(raw, width);
                if (stats_mod.isNanBits(raw, width)) bounds.addNan(key) else bounds.addKey(key);
            },
            // Numbers arrive in runs.
            .signed, .unsigned => unreachable,
        }
    }

    /// `observe` for values of one width that follow each other.
    fn observeRun(chunk: *ChunkWriter, out: *const FileOutput, run: []const u8) Error!void {
        const leaf = chunk.leaf;
        if (!out.tracksBounds() or leaf.order == .none) return;
        const width = leaf.width().?;
        switch (leaf.physical_type) {
            .int32, .int64, .float, .double => chunk.page.bounds.addRun(leaf.physical_type, leaf.order, run),
            else => if (width <= 8 and leaf.order != .ieee) try chunk.page.bounds.addBytesRun(out.allocator, leaf.order, width, run) else {
                var at: usize = 0;
                while (at < run.len) : (at += width) try chunk.observe(out, run[at..][0..width]);
            },
        }
    }

    // --- Pages ---

    /// Ends the open page, if it holds anything.
    pub fn endPage(chunk: *ChunkWriter, out: *FileOutput) Error!void {
        if (chunk.page.entries == 0) return;
        const indices = try chunk.takeIndices(out);
        const full = chunk.passesBound(out);
        const ahead = chunk.valuesAhead();
        switch (try chunk.weigh(out, indices, if (full) 0 else ahead)) {
            .keep => {
                try chunk.writePage(out, indices, ahead == 0);
                if (full) try chunk.endDictionary(out);
            },
            .end => {
                try chunk.writePage(out, indices, ahead == 0);
                try chunk.endDictionary(out);
            },
            .drop => {
                try chunk.dropDictionary(out);
                try chunk.writePage(out, &.{}, ahead == 0);
            },
        }
    }

    // --- Whether the dictionary pays ---

    /// The least values of a page that say something of the values to come, and how many of
    /// those count at most. More would not change the answer often.
    const least_weighed = 256;
    const most_ahead = 128 * 1024;

    /// The values that are likely to follow in the chunk, up to `most_ahead`.
    fn valuesAhead(chunk: *const ChunkWriter) usize {
        if (chunk.rows == 0 or chunk.rows > chunk.likely_rows) return most_ahead;
        return @intCast(@min(most_ahead, @as(u128, chunk.values) * (chunk.likely_rows - chunk.rows) / chunk.rows));
    }

    /// Whether the chunk goes on with its dictionary, ends it with the open page, whose indices
    /// these are, or does without one, if no page has used it. That takes a trial of the page.
    /// So it is found out on the first page that says enough, and again on one of which most
    /// values are new, or if the answer was close, when the chunk has four times as many. A
    /// chunk that goes by an earlier one tries only a page of which most values are new.
    fn weigh(chunk: *ChunkWriter, out: *FileOutput, indices: []const u32, ahead: usize) Error!enum { keep, end, drop } {
        if (!chunk.leaf.weighs or indices.len == 0) return .keep;
        const first = chunk.dictionary.earlier.count == 0;
        const new = chunk.dictionary.len() - chunk.dictionary.earlier.count;
        const asked = if (chunk.clear) new > indices.len / 2 else chunk.values >= chunk.weigh_at;
        if (!asked) return .keep;
        // If nothing follows, only a page that can do without the dictionary has a choice.
        if (if (ahead == 0) !first else indices.len < least_weighed) return .keep;
        if (chunk.leaf.width() == null) try chunk.spellOut(out, indices);
        if (first and new == indices.len) {
            // The dictionary holds the values of the page once more, and needs their indices on
            // top. Those to come look as new, so no trial can speak for it.
            chunk.tried = true;
            chunk.dropped = true;
            return .drop;
        }
        const share = (try chunk.trial(out, indices)).share(ahead, first);
        chunk.clear = share < 0.9;
        chunk.weigh_at = 4 * chunk.values;
        chunk.tried = true;
        chunk.dropped = share > 1 and first;
        return if (share <= 1) .keep else if (first) .drop else .end;
    }

    /// The open page, which holds its values as PLAIN bytes, with the dictionary and without.
    /// `indices` are those of its values.
    fn trial(chunk: *ChunkWriter, out: *FileOutput, indices: []const u32) Error!dict_encoding.Trial {
        const dictionary = &chunk.dictionary;
        const earlier = dictionary.earlier;
        // Values are numbered as they come, so the largest index of a half tells how many had.
        const half = @max(earlier.count, dict_encoding.maxIndex(indices[0 .. (indices.len + 1) / 2]) + 1);
        const with = try chunk.sizeAs(out, indices, .rle_dictionary, std.math.maxInt(usize));
        return .{
            .values = indices.len,
            .new = .{ half - earlier.count, dictionary.len() - half },
            .plain = try chunk.sizeWithout(out),
            .indices = with,
            .added = try chunk.sizeOfAdded(out),
        };
    }

    /// What the values that the open page adds to the dictionary take in the file.
    fn sizeOfAdded(chunk: *ChunkWriter, out: *FileOutput) Error!usize {
        const from = chunk.dictionary.earlier.bytes;
        const added = chunk.dictionary.plain.items[from..];
        if (chunk.leaf.compression.codec == .uncompressed or added.len == 0) return added.len;
        const stored = try out.compress(chunk.leaf.compression, added, .{}, 0);
        // The dictionary of a chunk that ends with this page.
        if (from == 0) try out.kept.dictionary.keep(out.allocator, .{ .encoding = .plain, .size = added.len }, stored);
        return stored.len;
    }

    /// What the open page, whose values are its PLAIN bytes, takes in the file without a
    /// dictionary. If the leaf leaves the encoding open, it is settled by this page.
    fn sizeWithout(chunk: *ChunkWriter, out: *FileOutput) Error!usize {
        const any = std.math.maxInt(usize);
        if (chunk.leaf.encoding) |given| return chunk.sizeAs(out, &.{}, given, any);
        chunk.tried = true;
        chunk.encoding = .plain;
        var least = try chunk.sizeAs(out, &.{}, .plain, any);
        // PLAIN values are read fastest, so another encoding has to save a twentieth of them.
        var below = least - least / 20;
        const others: []const metadata.Encoding = switch (chunk.leaf.physical_type) {
            .int32, .int64 => &.{.delta_binary_packed},
            .float, .double => &.{.byte_stream_split},
            .byte_array => &.{ .delta_length_byte_array, .delta_byte_array },
            .fixed_len_byte_array => &.{.delta_byte_array},
            .boolean => &.{.rle},
            else => unreachable,
        };
        for (others) |encoding| {
            const size = try chunk.sizeAs(out, &.{}, encoding, below);
            if (size >= below) continue;
            chunk.encoding = encoding;
            least = size;
            below = size;
        }
        return least;
    }

    /// What the open page takes in the file with `indices`, or without any in `encoding`. The
    /// page is kept in this form if it takes less than `below`.
    fn sizeAs(chunk: *ChunkWriter, out: *FileOutput, indices: []const u32, encoding: metadata.Encoding, below: usize) Error!usize {
        const body = try chunk.build(out, indices, encoding);
        if (chunk.leaf.compression.codec == .uncompressed) return body.size;
        const stored = try chunk.compressed(out, body);
        const form = if (indices.len > 0) &out.kept.with else &out.kept.without;
        if (stored.len < below) try form.keep(out.allocator, body, stored);
        return stored.len;
    }

    /// Writes the levels of the open page to the payload, and its values behind them: as
    /// `indices`, if there are any, or in `encoding`. PLAIN values stay in the page.
    fn build(chunk: *ChunkWriter, out: *FileOutput, indices: []const u32, encoding: metadata.Encoding) Error!Body {
        const page = &chunk.page;
        const leaf = chunk.leaf;
        // Levels take up to three bytes each, and indices four, whatever the encoding makes of
        // them. An allocation that fails inside a write would come out as `WriteFailed`.
        out.payload.clearRetainingCapacity();
        try out.payload.ensureTotalCapacityPrecise(6 * page.entries + 4 * indices.len + 64);
        const prefixed = out.options.page_version == .v1;
        var body: Body = .{ .encoding = encoding };
        if (leaf.max_repetition_level > 0) body.sections.repetition = try writeLevels(&out.payload, page.repetition.items, leaf.max_repetition_level, prefixed);
        if (leaf.isNested()) {
            body.sections.definition = try writeLevels(&out.payload, page.definition.items, leaf.max_definition_level, prefixed);
        } else if (leaf.max_definition_level > 0) body.sections.definition = try chunk.writeValidity(out, prefixed);
        if (!prefixed) body.prefix = body.sections.repetition + body.sections.definition;
        if (indices.len > 0) {
            try dict_encoding.encodeIndices(&out.payload.writer, indices, chunk.dictionary.len());
        } else if (encoding != .plain) try chunk.encodeValues(out, encoding);
        body.size = out.payload.written().len + if (encoding == .plain) page.plain.len() else 0;
        return body;
    }

    /// The page that `build` made, as it is stored.
    fn compressed(chunk: *ChunkWriter, out: *FileOutput, body: Body) Error![]const u8 {
        return out.compress(chunk.leaf.compression, out.payload.written(), if (body.encoding == .plain) chunk.page.plain else .{}, body.prefix);
    }

    /// Puts the byte arrays that `indices` stand for into the open page as PLAIN bytes.
    fn spellOut(chunk: *ChunkWriter, out: *FileOutput, indices: []const u32) Error!void {
        var total: usize = 0;
        for (indices) |index| total += chunk.dictionary.plainOf(index).len;
        const values = try chunk.page.plain.add(out.allocator, total, chunk.mostPlain(out));
        var at: usize = 0;
        for (indices) |index| {
            const value = chunk.dictionary.plainOf(index);
            plain_encoding.copyBytes(values[at..][0..value.len], value);
            at += value.len;
        }
    }

    /// Does without a dictionary that no page has used yet.
    fn dropDictionary(chunk: *ChunkWriter, out: *FileOutput) Error!void {
        chunk.indexed = false;
        chunk.freeDictionary(out.allocator);
        if (chunk.offset != null) try chunk.place(out);
    }

    // --- Pages in the file ---

    /// Encodes and compresses the open page, whose values are `indices` or its PLAIN bytes, and
    /// writes it or lets it wait. `ends` tells whether no values are likely to follow.
    fn writePage(chunk: *ChunkWriter, out: *FileOutput, indices: []const u32, ends: bool) Error!void {
        const page = &chunk.page;
        const leaf = chunk.leaf;
        // A page of few values says little of those to come, and is PLAIN.
        if (chunk.encoding == null and !chunk.indexed and page.values >= @as(usize, if (ends) 1 else least_weighed)) _ = try chunk.sizeWithout(out);
        const encoding: metadata.Encoding = if (indices.len > 0) .rle_dictionary else if (chunk.indexed) .plain else chunk.encoding orelse .plain;
        const form = if (indices.len > 0) &out.kept.with else &out.kept.without;
        const kept = if (form.body) |body| body.encoding == encoding else false;
        const body = if (kept) form.body.? else try chunk.build(out, indices, encoding);
        // The next page needs the room again, unless its values are byte arrays.
        if (indices.len > 0 and leaf.width() == null) page.plain.list.clearAndFree(out.allocator) else if (encoding != .plain) page.plain.list.clearRetainingCapacity();
        const compresses = leaf.compression.codec != .uncompressed;
        const stored: [2][]const u8 = if (kept) .{ form.stored.items, &.{} } else if (compresses) .{ try chunk.compressed(out, body), &.{} } else .{ out.payload.written(), page.plain.bytes() };
        const header = try out.pageHeader(.data, .{ .entries = page.entries, .rows = page.rows, .nulls = page.bounds.nulls, .encoding = encoding, .sections = body.sections, .compressed = compresses }, body.size, stored);
        try chunk.addRaw(header.len + body.size);
        chunk.encodings.add(encoding);
        const size = header.len + stored[0].len + stored[1].len;
        try chunk.recordPage(out, if (chunk.waits) chunk.waiting_bytes else out.position, size);
        const parts = [_][]const u8{ header, stored[0], stored[1] };
        if (chunk.waits) {
            const span = try storeParts(out, &parts);
            // Pages of one chunk that follow each other are one span.
            const last = chunk.waiting.items.len -% 1;
            if (chunk.waiting.items.len > 0 and chunk.waiting.items[last].at + chunk.waiting.items[last].len == span.at) {
                chunk.waiting.items[last].len += span.len;
            } else try chunk.waiting.append(out.allocator, span);
            chunk.waiting_bytes += size;
        } else try out.write(&parts);
        out.kept.forget();
        page.clear(leaf);
        chunk.dictionary.newPage();
    }

    /// Ends dictionary encoding for the rest of the chunk. Its values were not as those to
    /// come, so the next page settles their encoding, if that is open.
    fn endDictionary(chunk: *ChunkWriter, out: *FileOutput) Error!void {
        chunk.indexed = false;
        chunk.encoding = chunk.leaf.knownEncoding();
        if (chunk.offset != null) try chunk.place(out) else chunk.waiting_dictionary = try storeParts(out, &try chunk.dictionaryPage(out));
        // The values and their hash table often take more memory than the pages.
        chunk.freeDictionary(out.allocator);
    }

    /// The chunk's place is where the file ends now: writes its dictionary page, if any value
    /// is in it, and then the pages that wait. The pages to come follow them.
    fn place(chunk: *ChunkWriter, out: *FileOutput) Error!void {
        std.debug.assert(chunk.waits);
        chunk.offset = out.position;
        if (chunk.waiting_dictionary) |span| {
            try chunk.copyWaiting(out, span);
            chunk.has_dictionary = true;
        } else if (chunk.dictionary.len() > 0) {
            try out.write(&try chunk.dictionaryPage(out));
            chunk.has_dictionary = true;
        }
        chunk.data_offset = out.position;
        for (chunk.pages.items) |*entry| entry.offset = std.math.add(u64, entry.offset, out.position) catch return error.MetadataTooLarge;
        for (chunk.waiting.items) |span| try chunk.copyWaiting(out, span);
        chunk.waiting.clearRetainingCapacity();
        chunk.waits = false;
    }

    fn copyWaiting(chunk: *const ChunkWriter, out: *FileOutput, span: PageStore.Span) Error!void {
        _ = chunk;
        out.position = std.math.add(u64, out.position, span.len) catch return error.MetadataTooLarge;
        if (out.position > std.math.maxInt(i64)) return error.MetadataTooLarge;
        try out.store.write(out.sink, span);
    }

    fn storeParts(out: *FileOutput, parts: []const []const u8) Error!PageStore.Span {
        const at = out.store.len;
        for (parts) |part| try out.store.append(out.allocator, part);
        return .{ .at = at, .len = out.store.len - at };
    }

    /// The header and the stored bytes of the dictionary page.
    fn dictionaryPage(chunk: *ChunkWriter, out: *FileOutput) Error![2][]const u8 {
        const values = chunk.dictionary.plain.items;
        const compression = chunk.leaf.compression;
        const kept = &out.kept.dictionary;
        const is_kept = if (kept.body) |body| body.size == values.len else false;
        const stored = if (is_kept) kept.stored.items else if (compression.codec == .uncompressed) values else try out.compress(compression, values, .{}, 0);
        const header = try out.pageHeader(.dictionary, .{ .entries = chunk.dictionary.len() }, values.len, .{ stored, &.{} });
        try chunk.addRaw(header.len + values.len);
        return .{ header, stored };
    }

    /// Ends the chunk and writes what is left of it where the file ends now, or after its
    /// pages that are there. Its record goes to `out.chunks`, which has the room.
    pub fn finish(chunk: *ChunkWriter, out: *FileOutput) Error!void {
        // With the values of the open page the dictionary is complete, so it can go first, and
        // the page after it without a wait.
        var indices = try chunk.takeIndices(out);
        if (try chunk.weigh(out, indices, 0) == .drop) {
            try chunk.dropDictionary(out);
            indices = &.{};
        }
        if (chunk.waits) try chunk.place(out);
        if (chunk.page.entries > 0) try chunk.writePage(out, indices, true);
        const learned = &chunk.leaf.learned;
        if (chunk.tried) learned.* = .{ .chunks = Learned.most_chunks, .plain = chunk.dropped, .encoding = chunk.encoding } else learned.chunks -|= 1;
        const bounds = &chunk.bounds;
        const stats: ?stats_mod.ChunkStats = if (!out.options.statistics) null else if (bounds.count == 0 and bounds.nans == 0) .{ .nulls = bounds.nulls, .nans = 0, .min = null, .max = null } else .{
            .nulls = bounds.nulls,
            .nans = bounds.nans,
            .min = try out.storeBoundOf(chunk.leaf, bounds, false),
            .max = try out.storeBoundOf(chunk.leaf, bounds, true),
        };
        const first_page = out.pages.items.len;
        try out.pages.appendSlice(out.allocator, chunk.pages.items);
        out.chunks.appendAssumeCapacity(.{
            .offset = chunk.offset.?,
            .data_offset = chunk.data_offset,
            .dictionary_offset = if (chunk.has_dictionary) chunk.offset else null,
            .encodings = chunk.encodings,
            .size = out.position - chunk.offset.?,
            .raw_size = chunk.raw,
            .values = chunk.values,
            .stats = stats,
            .first_page = first_page,
            .page_count = chunk.pages.items.len,
        });
    }

    fn addRaw(chunk: *ChunkWriter, bytes: usize) Error!void {
        chunk.raw = std.math.add(u64, chunk.raw, bytes) catch return error.MetadataTooLarge;
        if (chunk.raw > std.math.maxInt(i64)) return error.MetadataTooLarge;
    }

    /// Folds the finished page into the chunk and, for a leaf with an order, keeps its index
    /// entry when the file gets a page index.
    fn recordPage(chunk: *ChunkWriter, out: *FileOutput, offset: u64, size: u64) Error!void {
        const page = &chunk.page;
        const leaf = chunk.leaf;
        if (out.options.page_index and leaf.order != .none) {
            const bounds = &page.bounds;
            var entry: PageEntry = .{ .offset = offset, .size = size, .first_row = chunk.paged_rows, .nulls = bounds.nulls, .null_page = bounds.count == 0 and bounds.nans == 0, .valid = true };
            if (!entry.null_page) {
                const lo = try out.storeBoundOf(leaf, bounds, false);
                const hi = if (lo != null) try out.storeBoundOf(leaf, bounds, true) else null;
                entry.valid = hi != null;
                entry.lo = lo orelse .{};
                entry.hi = hi orelse .{};
                entry.lo_key = stats_mod.boundKey(bounds, false);
                entry.hi_key = stats_mod.boundKey(bounds, true);
            }
            if (out.indexed_pages * @sizeOf(PageEntry) + out.bound_bytes.items.len >= out.options.max_footer_bytes) return error.MetadataTooLarge;
            try chunk.pages.append(out.allocator, entry);
            out.indexed_pages += 1;
        }
        chunk.paged_rows += page.rows;
        try chunk.bounds.merge(out.allocator, leaf.order, &page.bounds);
    }

    /// Writes the definition levels of a flat page.
    fn writeValidity(chunk: *ChunkWriter, out: *FileOutput, prefixed: bool) Error!usize {
        const page = &chunk.page;
        if (page.values == page.entries) return writeLevelRun(&out.payload, 1, page.entries, 1, prefixed);
        out.levels.clearRetainingCapacity();
        try out.levels.ensureTotalCapacityPrecise(out.allocator, page.entries);
        for (0..page.entries) |i| out.levels.appendAssumeCapacity(@intFromBool(bits.get(page.validity.items, i)));
        return writeLevels(&out.payload, out.levels.items, 1, prefixed);
    }

    /// Encodes the page's PLAIN bytes into the payload with an encoding other than PLAIN.
    fn encodeValues(chunk: *ChunkWriter, out: *FileOutput, encoding: metadata.Encoding) Error!void {
        const allocator = out.allocator;
        const plain = chunk.page.plain.bytes();
        const count_of = chunk.page.values;
        // No delta or run encoding of a page exceeds twice its PLAIN bytes plus
        // a few headers; reserving that keeps allocation failures out of the sink.
        try out.payload.ensureUnusedCapacity(2 * plain.len + 256);
        const writer = &out.payload.writer;
        switch (encoding) {
            .delta_binary_packed => switch (chunk.leaf.physical_type) {
                inline .int32, .int64 => |physical| {
                    const Value = if (physical == .int32) i32 else i64;
                    const values = try allocator.alloc(Value, count_of);
                    defer allocator.free(values);
                    for (values, 0..) |*value, i| value.* = std.mem.readInt(Value, plain[i * @sizeOf(Value) ..][0..@sizeOf(Value)], .little);
                    try delta.encodeBinaryPacked(Value, writer, values);
                },
                else => unreachable,
            },
            .delta_length_byte_array => try delta.encodeLengthByteArray(allocator, writer, plain, count_of),
            .delta_byte_array => if (chunk.leaf.physical_type == .fixed_len_byte_array)
                try delta.encodeFixedByteArray(allocator, writer, plain, chunk.leaf.type_length, count_of)
            else
                try delta.encodeByteArray(allocator, writer, plain, count_of),
            .byte_stream_split => try byte_stream_split.encode(allocator, writer, plain, chunk.leaf.width().?),
            .rle => try rle.encodeBooleans(allocator, &out.payload, plain, count_of),
            else => unreachable,
        }
    }
};

/// The chunks of a row group whose rows arrive for all its columns together.
pub const OpenGroup = struct {
    chunks: []ChunkWriter,
    rows: u64 = 0,

    pub fn init(out: *const FileOutput, leaves: []const Leaf) error{OutOfMemory}!OpenGroup {
        const group: OpenGroup = .{ .chunks = try out.allocator.alloc(ChunkWriter, leaves.len) };
        for (group.chunks, leaves, 0..) |*chunk, leaf, i| {
            chunk.* = .{};
            chunk.begin(out, leaf, i == 0, 0);
        }
        return group;
    }

    pub fn deinit(group: *OpenGroup, allocator: std.mem.Allocator) void {
        for (group.chunks) |*chunk| chunk.deinit(allocator);
        allocator.free(group.chunks);
        group.* = undefined;
    }

    /// Writes the group and starts an empty one.
    pub fn finish(group: *OpenGroup, out: *FileOutput) Error!void {
        try out.reserveGroup(group.chunks.len);
        for (group.chunks) |*chunk| {
            try chunk.finish(out);
            // Each of the chunks to come may build its dictionary only now, with its last page.
            // The memory of this one is enough for the next.
            chunk.release(out.allocator);
        }
        try out.endGroup(group.rows, group.chunks.len);
        for (group.chunks, 0..) |*chunk, i| chunk.begin(out, chunk.leaf, i == 0, group.rows);
        group.rows = 0;
    }
};

/// A page size as the i32 Thrift field that stores it. A value past i32 cannot
/// be named in a page header, so it is refused.
pub fn pageSize(value: anytype) error{PageTooLarge}!i32 {
    return std.math.cast(i32, value) orelse error.PageTooLarge;
}

/// Writes one level section at the end of `payload`: the RLE/bit-packed hybrid
/// of `levels` at the bit width of `maximum`. A v1 section starts with its
/// 4-byte little-endian length; a v2 section has none, because its header holds
/// the length. Returns the section's byte length, including a v1 prefix. The
/// caller has checked that no level exceeds `maximum`.
fn writeLevels(payload: *std.Io.Writer.Allocating, levels: []const u8, maximum: u16, prefixed: bool) Error!usize {
    const section = try beginLevels(payload, prefixed);
    try rle.encodeHybrid(u8, &payload.writer, levels, rle.bitWidth(maximum));
    return finishLevels(payload, section, prefixed);
}

/// Writes a level section of `count` entries that all equal `level`; the bytes
/// are those `writeLevels` writes for that slice.
fn writeLevelRun(payload: *std.Io.Writer.Allocating, level: u16, count: usize, maximum: u16, prefixed: bool) Error!usize {
    const section = try beginLevels(payload, prefixed);
    try rle.encodeHybridRun(&payload.writer, level, count, rle.bitWidth(maximum));
    return finishLevels(payload, section, prefixed);
}

/// Where a level section starts, and where its runs begin after a v1 length.
const LevelSection = struct { start: usize, body: usize };

fn beginLevels(payload: *std.Io.Writer.Allocating, prefixed: bool) Error!LevelSection {
    const start = payload.written().len;
    if (prefixed) try payload.writer.writeInt(u32, 0, .little);
    return .{ .start = start, .body = payload.written().len };
}

/// Fills in a v1 section's length and returns the section's byte length.
fn finishLevels(payload: *std.Io.Writer.Allocating, section: LevelSection, prefixed: bool) Error!usize {
    if (prefixed) {
        const length = std.math.cast(u32, payload.written().len - section.body) orelse return error.PageTooLarge;
        std.mem.writeInt(u32, payload.written()[section.start..][0..4], length, .little);
    }
    return payload.written().len - section.start;
}

/// Copies the values of the slots that `validity` marks, from bit `start` on, to `dst`
/// without gaps. `slots` holds `len` values of `width` bytes, and `dst` as many as are marked.
fn packPresent(dst: []u8, slots: []const u8, width: usize, validity: []const u8, start: usize, len: usize) void {
    switch (width) {
        inline 4, 8 => |known| packWidth(dst, slots, known, validity, start, len),
        else => packWidth(dst, slots, width, validity, start, len),
    }
}

inline fn packWidth(dst: []u8, slots: []const u8, width: usize, validity: []const u8, start: usize, len: usize) void {
    var to: usize = 0;
    var from: usize = 0;
    while (from < len) : (from += 64) {
        const count = @min(64, len - from);
        var marked = bits.load64(validity, start + from);
        if (count < 64) marked &= (@as(u64, 1) << @intCast(count)) - 1;
        if (marked == std.math.maxInt(u64)) {
            @memcpy(dst[to..][0 .. 64 * width], slots[from * width ..][0 .. 64 * width]);
            to += 64 * width;
            continue;
        }
        while (marked != 0) : (marked &= marked - 1) {
            @memcpy(dst[to..][0..width], slots[(from + @ctz(marked)) * width ..][0..width]);
            to += width;
        }
    }
    std.debug.assert(to == dst.len);
}

test "[failure] - [page header]: a size past the i32 header field is refused" {
    try std.testing.expectEqual(@as(i32, std.math.maxInt(i32)), try pageSize(std.math.maxInt(i32)));
    try std.testing.expectError(error.PageTooLarge, pageSize(@as(u64, 1) << 31));
}

test "[unit] - [page store]: blocks that no page is in make room for a dictionary" {
    const gpa = std.testing.allocator;
    const block = PageStore.block_bytes;
    var store: PageStore = .{};
    defer store.deinit(gpa);
    const bytes = try gpa.alloc(u8, 3 * block + 1);
    defer gpa.free(bytes);
    @memset(bytes, 7);
    try store.append(gpa, bytes);
    // Every block is in use.
    store.giveUp(gpa, 2 * block);
    try std.testing.expectEqual(@as(usize, 4), store.blocks.items.len);
    store.len = 0;
    // The growth adds up until it is worth a block.
    store.giveUp(gpa, block / 2);
    try std.testing.expectEqual(@as(usize, 4), store.blocks.items.len);
    store.giveUp(gpa, block / 2);
    try std.testing.expectEqual(@as(usize, 3), store.blocks.items.len);
    try store.append(gpa, "page");
    store.giveUp(gpa, 10 * block);
    try std.testing.expectEqual(@as(usize, 1), store.blocks.items.len);
    var written: std.Io.Writer.Allocating = .init(gpa);
    defer written.deinit();
    try store.write(&written.writer, .{ .at = 0, .len = 4 });
    try std.testing.expectEqualStrings("page", written.written());
}

fn expectHybrid(levels: []const u16, bit_width: u8, expected: []const u8) !void {
    var buf: [256]u8 = undefined;
    var out = std.Io.Writer.fixed(&buf);
    try rle.encodeHybrid(u16, &out, levels, bit_width);
    try std.testing.expectEqualSlices(u8, expected, out.buffered());
    var decoder = try rle.Decoder.init(out.buffered(), bit_width);
    var decoded: [256]u16 = undefined;
    try decoder.decode(u16, decoded[0..levels.len]);
    try std.testing.expectEqualSlices(u16, levels, decoded[0..levels.len]);
}

test "[unit] - [level encoder]: thirty equal levels form one RLE run" {
    // Header 30 << 1 = 0x3c, then the one-byte value 1.
    try expectHybrid(&@as([30]u16, @splat(1)), 1, &.{ 0x3c, 0x01 });
}

test "[edge] - [level encoder]: eight equal levels at bit width 1 stay bit-packed" {
    // Below the bit width 1 threshold of 24 values, the run is packed: header 0x03, byte 0xff.
    try expectHybrid(&@as([8]u16, @splat(1)), 1, &.{ 0x03, 0xff });
}

test "[unit] - [level encoder]: alternating levels form one bit-packed group" {
    // Header (1 << 1) | 1 = 0x03. Level 1 at positions 1, 3, 5, 7 sets bits 1, 3, 5, 7.
    try expectHybrid(&.{ 0, 1, 0, 1, 0, 1, 0, 1 }, 1, &.{ 0x03, 0xaa });
}

test "[edge] - [level encoder]: all-null levels form one RLE run of zeros" {
    // Header 24 << 1 = 0x30, then the value 0.
    try expectHybrid(&@as([24]u16, @splat(0)), 1, &.{ 0x30, 0x00 });
}

test "[edge] - [level encoder]: a section ending mid-group zero-fills its last group" {
    // Two groups: the first holds 0,1,0,1,0,1,0,1 (0xaa); the second holds
    // 0,1,0,1,0 and three zero pad values (0x0a). Header (2 << 1) | 1 = 0x05.
    try expectHybrid(&.{ 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0 }, 1, &.{ 0x05, 0xaa, 0x0a });
}

test "[edge] - [level encoder]: a literal run takes values from the RLE run after it" {
    // Levels 0,1 are the literal run. It is padded to a group with six zeros
    // from the 41-zero run that follows; the 35 zeros left form one RLE run.
    // Header (1 << 1) | 1 = 0x03, the group 0,1,0,0,0,0,0,0 = 0x02, then the RLE
    // header 35 << 1 = 0x46 and the value 0.
    var levels: [43]u16 = @splat(0);
    levels[1] = 1;
    try expectHybrid(&levels, 1, &.{ 0x03, 0x02, 0x46, 0x00 });
}

test "[unit] - [level encoder]: runs around a group of 8 mix RLE and bit-packed runs" {
    // Two bit width 2 values per level. Literal group 1,2,1,2,1,2,1,2 packs to
    // 0x99 0x99 under header 0x03. Twelve 3s form one RLE run: header 12 << 1 = 0x18,
    // value 0x03. The tail 0,1,2 is one group, 0x24 0x00, under header 0x03.
    var levels: [23]u16 = undefined;
    for (levels[0..8], 0..) |*level, i| level.* = if (i % 2 == 0) 1 else 2;
    @memset(levels[8..20], 3);
    levels[20..23].* = .{ 0, 1, 2 };
    try expectHybrid(&levels, 2, &.{ 0x03, 0x99, 0x99, 0x18, 0x03, 0x03, 0x24, 0x00 });
}

test "[unit] - [level encoder]: bit width 9 stores RLE values in two bytes" {
    // Header 8 << 1 = 0x10, then the value 300 = 0x012c little-endian.
    try expectHybrid(&@as([8]u16, @splat(300)), 9, &.{ 0x10, 0x2c, 0x01 });
}

test "[unit] - [level encoder]: bit width 9 packs a group into nine bytes" {
    // Value 256 sets bit 8, which is bit 0 of the second byte.
    try expectHybrid(&.{ 256, 0, 0, 0, 0, 0, 0, 0 }, 9, &.{ 0x03, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00 });
}

test "[unit] - [level encoder]: a level section starts with its byte length" {
    var payload: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer payload.deinit();
    _ = try writeLevels(&payload, &@as([30]u8, @splat(1)), 1, true);
    try std.testing.expectEqualSlices(u8, &.{ 0x02, 0x00, 0x00, 0x00, 0x3c, 0x01 }, payload.written());
}

test "[property] - [level encoder]: levels decode to the input through the reader's decoder" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    const maxima = [_]u16{ 1, 2, 3, 7, 255, 256, 65535 };
    var levels: [200]u16 = undefined;
    var encoded: [2048]u8 = undefined;
    for (0..200) |_| {
        const maximum = maxima[random.uintLessThan(usize, maxima.len)];
        const count = random.uintLessThan(usize, levels.len + 1);
        var i: usize = 0;
        while (i < count) {
            const value = random.uintAtMost(u16, maximum);
            const run = @min(count - i, 1 + random.uintLessThan(usize, 20));
            @memset(levels[i..][0..run], value);
            i += run;
        }
        var out = std.Io.Writer.fixed(&encoded);
        try rle.encodeHybrid(u16, &out, levels[0..count], rle.bitWidth(maximum));
        var decoder = try rle.Decoder.init(out.buffered(), rle.bitWidth(maximum));
        var decoded: [200]u16 = undefined;
        try decoder.decode(u16, decoded[0..count]);
        try std.testing.expectEqualSlices(u16, levels[0..count], decoded[0..count]);
    }
}
