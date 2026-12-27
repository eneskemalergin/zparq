//! `stream` reads the top-level fields of a file through the Arrow C stream of a
//! `RecordBatchReader`, and touches every byte of every buffer, as a consumer would. It prints the
//! number of rows, batches, and bytes, or `refused` and the name of the error.
//!
//! The digests of a field do not depend on the size of the batches or on the layout of its strings.
//! They cover a byte for each row that tells whether it has a value, then for each value its bytes,
//! with the length first for byte arrays. Nested values are hashed as text. The programs of the
//! other readers print the same digests, and `checks/real_peers.py` compares them.

const std = @import("std");
const zparq = @import("zparq");

const cells = @import("cells");
const support = @import("../support.zig");

const Cell = cells.Cell;
const Io = std.Io;
const Sha256 = std.crypto.hash.sha2.Sha256;
const arrow = zparq.arrow;

pub const commands = [_]support.Command{.{ .name = "stream", .run = run, .usage =
    \\[OPTION...] FILE
    \\  --columns A,B       only these fields, in the order of the file
    \\  --rows A:B,C:D      only the rows from A up to B, and so on, which rise and lie apart
    \\  --dictionary 0,3    these fields as dictionary arrays
    \\  --views 0,3         these fields as view arrays
    \\  --digest            a line for each field: its number, name, rows, nulls, and digests
    \\  --repeat N          read the file N times, and print the last
    \\  --footer            only the bytes of the footer, and those that an open reader holds for it
}};

const Options = struct {
    columns: []const u8 = "",
    rows: []const u8 = "",
    dictionary: []const usize = &.{},
    views: []const usize = &.{},
    digest: bool = false,
    repeat: usize = 1,
    footer: bool = false,
};

fn run(init: std.process.Init, args: *support.Arguments, out: *Io.Writer) !u8 {
    const options = try args.options(Options);
    const file = try Io.Dir.cwd().openFile(init.io, try args.take([]const u8), .{});
    defer file.close(init.io);
    if (options.footer) {
        var reader = try zparq.openFile(init.gpa, init.io, file, .{});
        defer reader.deinit();
        try out.print("footer_bytes={d} held_bytes={d}\n", .{ reader.footer_len, reader.arena.queryCapacity() });
        return 0;
    }
    var unused: [64]u8 = undefined;
    var nowhere: Io.Writer.Discarding = .init(&unused);
    for (1..options.repeat + 1) |time| {
        const to = if (time == options.repeat) out else &nowhere.writer;
        stream(init, file, options, to) catch |err| try to.print("refused {t}\n", .{err});
    }
    return 0;
}

fn stream(init: std.process.Init, file: Io.File, options: Options, out: *Io.Writer) !void {
    const arena = init.arena.allocator();
    var reader = try zparq.openFile(init.gpa, init.io, file, .{});
    defer reader.deinit();
    var fields: std.ArrayList(usize) = .empty;
    var names = std.mem.tokenizeScalar(u8, options.columns, ',');
    while (names.next()) |name| try fields.append(arena, reader.fieldIndex(name) orelse return error.NoSuchField);
    std.mem.sort(usize, fields.items, {}, std.sort.asc(usize));
    const ranges = if (options.rows.len > 0) try rowRanges(arena, reader.metadata.row_groups, options.rows) else null;

    var records = try support.streamOf(try zparq.RecordBatchReader.init(init.gpa, &reader, .{
        .fields = fields.items,
        .rows = ranges,
        .gather = ranges != null,
        .dictionary_fields = options.dictionary,
        .view_fields = options.views,
    }));
    defer records.release.?(&records);
    var schema = support.schemaOf(&records) catch return refuse(&records, out);
    defer schema.release.?(&schema);
    const types = schema.children.?[0..@intCast(schema.n_children)];
    const digests = try arena.alloc(Digest, if (options.digest) types.len else 0);
    @memset(digests, .{});

    var rows: u64 = 0;
    var batches: u64 = 0;
    var largest: u64 = 0;
    var read: Bytes = .{};
    while (true) : (batches += 1) {
        var batch: arrow.Array = .{};
        if (records.get_next.?(&records, &batch) != 0) return refuse(&records, out);
        const release = batch.release orelse break;
        defer release(&batch);
        const before = read.count;
        for (types, batch.children.?, 0..) |type_of, array, i| {
            if (options.digest) try digests[i].add(type_of, array) else read.add(type_of, array);
        }
        largest = @max(largest, read.count - before);
        rows += @intCast(batch.length);
    }
    try out.print("pass rows={d} batches={d} bytes={d} largest={d} sum={x}\n", .{ rows, batches, read.count, largest, read.sum });
    for (digests, 0..) |*digest, i| {
        try out.print("FIELD {d} {s} {d} {d} {x} {x} {x}\n", .{ i, types[i].name.?, digest.rows, digest.nulls, &digest.present.final(), &digest.lengths.final(), &digest.values.final() });
    }
}

fn refuse(records: *arrow.Stream, out: *Io.Writer) !void {
    try out.print("refused {s}\n", .{records.get_last_error.?(records) orelse "StreamFailed"});
}

fn rowRanges(arena: std.mem.Allocator, groups: []const zparq.metadata.RowGroup, text: []const u8) ![]const zparq.RowRange {
    var ranges: std.ArrayList(zparq.RowRange) = .empty;
    var parts = std.mem.tokenizeAny(u8, text, ":,");
    var group: usize = 0;
    var start: u64 = 0;
    while (parts.next()) |part| {
        var row = try std.fmt.parseInt(u64, part, 10);
        const end = try std.fmt.parseInt(u64, parts.next() orelse return error.Usage, 10);
        while (row < end) {
            while (group < groups.len and row >= start + @as(u64, @intCast(groups[group].num_rows))) : (group += 1) start += @intCast(groups[group].num_rows);
            if (group == groups.len) return error.RowOutOfRange;
            const last = @min(end, start + @as(u64, @intCast(groups[group].num_rows)));
            try ranges.append(arena, .{ .group = group, .start = row - start, .end = last - start });
            row = last;
        }
    }
    return ranges.items;
}

const Bytes = struct {
    count: u64 = 0,
    sum: u64 = 0,

    fn add(read: *Bytes, schema: *const arrow.Schema, array: *const arrow.Array) void {
        if (array.n_buffers == 0) return;
        const rows: usize = @intCast(array.length + array.offset);
        const buffers = array.buffers.?;
        read.buffer(buffers[0], (rows + 7) / 8);
        switch (cells.kindOf(schema)) {
            .structure => {},
            .boolean => read.buffer(buffers[1], (rows + 7) / 8),
            .fixed => read.buffer(buffers[1], rows * (cells.widthOf(schema) orelse 0)),
            .list => read.buffer(buffers[1], (rows + 1) * 4),
            .bytes => if (array.dictionary) |dictionary| {
                read.buffer(buffers[1], rows * 4);
                read.add(schema.dictionary.?, dictionary);
            } else if (schema.format.?[0] == 'v') {
                const sizes: [*]align(1) const i64 = @ptrCast(buffers[3].?);
                read.buffer(buffers[1], rows * @sizeOf(cells.View));
                read.buffer(buffers[2], @intCast(sizes[0]));
                read.buffer(buffers[3], 8);
            } else {
                const ends: [*]align(1) const i32 = @ptrCast(buffers[1].?);
                read.buffer(buffers[1], (rows + 1) * 4);
                read.buffer(buffers[2], @intCast(ends[rows]));
            },
        }
        for (0..@intCast(array.n_children)) |k| read.add(schema.children.?[k], array.children.?[k]);
    }

    fn buffer(read: *Bytes, pointer: ?*const anyopaque, len: usize) void {
        const bytes: [*]const u8 = @ptrCast(pointer orelse return);
        read.count += len;
        const Lanes = @Vector(4, u64);
        var lanes: Lanes = @splat(0);
        var at: usize = 0;
        while (at + 32 <= len) : (at += 32) lanes ^= @as(*align(1) const Lanes, @ptrCast(bytes + at)).*;
        var sum = @reduce(.Xor, lanes);
        while (at + 8 <= len) : (at += 8) sum ^= std.mem.readInt(u64, bytes[at..][0..8], .little);
        while (at < len) : (at += 1) sum ^= bytes[at];
        read.sum +%= sum;
    }
};

const Digest = struct {
    rows: u64 = 0,
    nulls: u64 = 0,
    present: Hash = .{},
    lengths: Hash = .{},
    values: Hash = .{},

    fn add(digest: *Digest, schema: *const arrow.Schema, array: *const arrow.Array) !void {
        const cell: Cell = .{ .schema = schema, .array = array, .index = @intCast(array.offset) };
        const rows: usize = @intCast(array.length);
        const end = cell.index + rows;
        const kind = cells.kindOf(schema);
        const width = if (kind == .fixed) cells.widthOf(schema) orelse return error.UnsupportedFormat else 0;
        digest.rows += rows;
        digest.present.putBits(cell.validity(), cell.index, rows);
        if (schema.n_children > 0) return for (cell.index..end) |index| {
            digest.nulls += @intFromBool(cell.at(index).isNull());
            try digest.values.putText(cell.at(index));
        };
        var index = cell.index;
        while (index < end) : (index += 1) {
            const first = index;
            if (cell.validity()) |bits| {
                while (index < end and cells.bitAt(bits, index)) index += 1;
            } else index = end;
            digest.nulls += @intFromBool(index < end);
            if (first < index) switch (kind) {
                .boolean => digest.values.putBits(cell.buffer(1), first, index - first),
                .bytes => for (first..index) |i| {
                    const value = cell.at(i).bytes();
                    digest.lengths.put(std.mem.asBytes(&std.mem.nativeToLittle(u32, @intCast(value.len))));
                    digest.values.put(value);
                },
                else => digest.values.put(cell.buffer(1)[first * width .. index * width]),
            };
        }
    }
};

const Hash = struct {
    sha: Sha256 = .init(.{}),
    buffer: [4096]u8 = undefined,
    len: usize = 0,

    fn put(hash: *Hash, bytes: []const u8) void {
        if (bytes.len > hash.buffer.len - hash.len) hash.flush();
        if (bytes.len > hash.buffer.len) return hash.sha.update(bytes);
        @memcpy(hash.buffer[hash.len..][0..bytes.len], bytes);
        hash.len += bytes.len;
    }

    fn flush(hash: *Hash) void {
        hash.sha.update(hash.buffer[0..hash.len]);
        hash.len = 0;
    }

    fn final(hash: *Hash) [Sha256.digest_length]u8 {
        hash.flush();
        return hash.sha.finalResult();
    }

    fn putBits(hash: *Hash, bits: ?[*]const u8, first: usize, count: usize) void {
        var bytes: [1024]u8 = @splat(1);
        var done: usize = 0;
        while (done < count) {
            const part = bytes[0..@min(bytes.len, count - done)];
            if (bits) |set| for (part, first + done..) |*byte, index| {
                byte.* = @intFromBool(cells.bitAt(set, index));
            };
            hash.put(part);
            done += part.len;
        }
    }

    fn putText(hash: *Hash, cell: Cell) !void {
        if (cell.isNull()) return hash.put("N");
        var text: [64]u8 = undefined;
        switch (cells.kindOf(cell.schema)) {
            .structure => {
                hash.put("{");
                for (0..@intCast(cell.array.n_children)) |k| try hash.putText(cell.child(k));
                hash.put("}");
            },
            .list => {
                const start, const end = cell.range();
                hash.put(try std.fmt.bufPrint(&text, "[{d}:", .{end - start}));
                for (start..end) |i| try hash.putText(cell.element(i));
                hash.put("]");
            },
            .boolean => hash.put(if (cell.boolean()) "T" else "F"),
            .bytes => {
                const value = cell.bytes();
                hash.put(try std.fmt.bufPrint(&text, "s{d}:", .{value.len}));
                hash.put(value);
            },
            .fixed => {
                if (cell.format().len != 1 or cells.widthOf(cell.schema) == null) return error.UnsupportedFormat;
                hash.put(if (cell.float()) |value|
                    try std.fmt.bufPrint(&text, "d{x:0>16};", .{@as(u64, @bitCast(value))})
                else
                    try std.fmt.bufPrint(&text, "i{d};", .{cell.integer().?}));
            },
        }
    }
};
