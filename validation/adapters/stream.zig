//! Streams every top-level field of a Parquet file through the default
//! RecordBatchReader and its Arrow C Stream export, as a consumer reads it.
//!
//!   zparq-stream [--digest] [--columns A,B] [--rows A:B,C:D] [--decode-budget BYTES] [--repeat N] [--dictionary LIST] [--views LIST] FILE
//!   zparq-stream --footer FILE
//!
//! With --columns, only the top-level fields of these names are read, in file order.
//! With --rows, only the rows from A up to B, and so on, counted over the whole file. The ranges
//! rise and lie apart, and `gather` fills whole batches from them.
//!
//! With --dictionary, the listed top-level fields are exported in dictionary
//! form, LIST being comma-separated field indices. Their digests and bytes are
//! those of the dictionary's values, so they compare with the plain output.
//! With --views, the listed fields are exported as binary or utf-8 view arrays,
//! and their digests are those of the bytes their views name.
//!
//! With --footer, prints the footer's length and the bytes its parsed metadata
//! takes, the size the memory formula's F term stands for.
//!
//! With --repeat N, the file is streamed N times in one process and only the
//! last stream's outcome is printed, so a timing can span many streams of a
//! short file. The runs read the same file handle, which every read addresses
//! by offset, so each run starts from the same state.
//!
//! The outcome is the first output. `pass rows=R batches=B bytes=N largest=N
//! sum=X` when the whole stream is read, or `refused ERROR`, with the name of
//! the error that the reader or the export returned. Without --digest, every
//! byte of every exported buffer is read, so the time of a run includes the
//! consumer's reads; `sum` is the XOR of those bytes, which keeps the reads. With --digest, a passing stream is followed by one line per top-level
//! field, `FIELD INDEX NAME ROWS NULLS VALIDITY LENGTHS VALUES`, where the last
//! three are SHA-256 digests over the field's rows in order: one byte per row
//! for validity (1 when present), a little-endian u32 per present row for the
//! length of each byte-array value, and the bytes of the present values. A null
//! row contributes to validity alone. checks/real_data.py computes the same
//! digests from PyArrow's batches, so they do not depend on where the batches
//! are cut.

const std = @import("std");
const zparq = @import("zparq");
const arrow = zparq.arrow;
const Sha256 = std.crypto.hash.sha2.Sha256;

/// A digest stream: bytes are buffered and hashed in blocks, in call order.
const Sink = struct {
    hash: Sha256 = Sha256.init(.{}),
    buffer: [4096]u8 = undefined,
    len: usize = 0,

    fn put(sink: *Sink, bytes: []const u8) void {
        if (bytes.len > sink.buffer.len - sink.len) {
            sink.hash.update(sink.buffer[0..sink.len]);
            sink.len = 0;
        }
        if (bytes.len > sink.buffer.len) return sink.hash.update(bytes);
        @memcpy(sink.buffer[sink.len..][0..bytes.len], bytes);
        sink.len += bytes.len;
    }

    fn finish(sink: *Sink) [Sha256.digest_length]u8 {
        sink.hash.update(sink.buffer[0..sink.len]);
        sink.len = 0;
        var out: [Sha256.digest_length]u8 = undefined;
        sink.hash.final(&out);
        return out;
    }
};

const Field = struct {
    rows: u64 = 0,
    nulls: u64 = 0,
    validity: Sink = .{},
    lengths: Sink = .{},
    values: Sink = .{},
};

/// The byte width of a fixed-width format string, or null for other formats.
fn width(format: []const u8) ?usize {
    if (format.len == 1) return switch (format[0]) {
        'c', 'C' => 1,
        's', 'S', 'e' => 2,
        'i', 'I', 'f' => 4,
        'l', 'L', 'g' => 8,
        else => null,
    };
    if (std.mem.eql(u8, format, "tdD") or std.mem.eql(u8, format, "tts") or std.mem.eql(u8, format, "ttm")) return 4;
    if (std.mem.startsWith(u8, format, "tt") or std.mem.startsWith(u8, format, "ts") or std.mem.eql(u8, format, "tdm")) return 8;
    if (std.mem.startsWith(u8, format, "d:")) return 16;
    if (std.mem.startsWith(u8, format, "w:")) return std.fmt.parseInt(usize, format[2..], 10) catch null;
    return null;
}

fn bitAt(bits: [*]const u8, index: usize) bool {
    return (bits[index >> 3] >> @intCast(index & 7)) & 1 == 1;
}

/// Hashes one dictionary field of one batch: each row's value is the dictionary
/// entry its index names, so the digest is the one of the plain field.
fn digestDictionary(array: *const arrow.Array, field: *Field) !void {
    const dictionary = array.dictionary.?;
    const length: usize = @intCast(array.length);
    const offset: usize = @intCast(array.offset);
    const buffers = array.buffers.?;
    const validity: ?[*]const u8 = if (array.n_buffers > 0 and buffers[0] != null) @ptrCast(buffers[0]) else null;
    const indices: [*]align(1) const i32 = @ptrCast(buffers[1].?);
    const ends: [*]align(1) const i32 = @ptrCast(dictionary.buffers.?[1].?);
    const data: [*]const u8 = @ptrCast(dictionary.buffers.?[2].?);
    for (0..length) |row| {
        const index = offset + row;
        const present = if (validity) |bits| bitAt(bits, index) else true;
        field.rows += 1;
        field.validity.put(if (present) "\x01" else "\x00");
        if (!present) {
            field.nulls += 1;
            continue;
        }
        const entry: usize = @intCast(indices[index]);
        const start: usize = @intCast(ends[entry]);
        const end: usize = @intCast(ends[entry + 1]);
        const length_bytes = std.mem.toBytes(std.mem.nativeTo(u32, @intCast(end - start), .little));
        field.lengths.put(&length_bytes);
        field.values.put(data[start..end]);
    }
}

/// Hashes one view field of one batch: each present row's value is the bytes
/// its view names, inline or in data buffer 0, so the digest is the one of the
/// plain field.
fn digestView(array: *const arrow.Array, field: *Field) !void {
    const length: usize = @intCast(array.length);
    const offset: usize = @intCast(array.offset);
    const buffers = array.buffers.?;
    const validity: ?[*]const u8 = if (array.n_buffers > 0 and buffers[0] != null) @ptrCast(buffers[0]) else null;
    const views: [*]const u8 = @ptrCast(buffers[1].?);
    const data: [*]const u8 = @ptrCast(buffers[2].?);
    for (0..length) |row| {
        const index = offset + row;
        const present = if (validity) |bits| bitAt(bits, index) else true;
        field.rows += 1;
        field.validity.put(if (present) "\x01" else "\x00");
        if (!present) {
            field.nulls += 1;
            continue;
        }
        const view = views[index * 16 ..][0..16];
        const size: usize = @intCast(std.mem.readInt(i32, view[0..4], .little));
        const value = if (size <= 12) view[4..][0..size] else blk: {
            const at: usize = @intCast(std.mem.readInt(i32, view[12..16], .little));
            break :blk data[at..][0..size];
        };
        const length_bytes = std.mem.toBytes(std.mem.nativeTo(u32, @intCast(size), .little));
        field.lengths.put(&length_bytes);
        field.values.put(value);
    }
}

/// Hashes one flat field of one batch, row by row, in the canonical form.
fn digestArray(format: []const u8, array: *const arrow.Array, field: *Field) !void {
    const length: usize = @intCast(array.length);
    const offset: usize = @intCast(array.offset);
    const buffers = array.buffers.?;
    const validity: ?[*]const u8 = if (array.n_buffers > 0 and buffers[0] != null) @ptrCast(buffers[0]) else null;
    const is_bool = std.mem.eql(u8, format, "b");
    const is_string = std.mem.eql(u8, format, "u") or std.mem.eql(u8, format, "z");
    const fixed = width(format);
    if (!is_bool and !is_string and fixed == null) return error.UnsupportedFormat;
    field.rows += length;
    putBits(&field.validity, validity, offset, length);
    // The present rows between two nulls are one run, which is hashed whole.
    var row: usize = 0;
    while (row < length) {
        const first = offset + row;
        var count: usize = 0;
        if (validity) |bits| {
            while (row + count < length and bitAt(bits, first + count)) count += 1;
        } else count = length;
        if (count == 0) {
            field.nulls += 1;
            row += 1;
            continue;
        }
        if (is_bool) {
            putBits(&field.values, @ptrCast(buffers[1].?), first, count);
        } else if (is_string) {
            const offsets: [*]align(1) const i32 = @ptrCast(buffers[1].?);
            const data: [*]const u8 = @ptrCast(buffers[2].?);
            for (offsets[first..][0..count], offsets[first + 1 ..][0..count]) |start, end| {
                const length_bytes = std.mem.toBytes(std.mem.nativeTo(u32, @intCast(end - start), .little));
                field.lengths.put(&length_bytes);
            }
            field.values.put(data[@intCast(offsets[first])..@intCast(offsets[first + count])]);
        } else {
            const size = fixed.?;
            const values: [*]const u8 = @ptrCast(buffers[1].?);
            field.values.put(values[first * size ..][0 .. count * size]);
        }
        row += count;
    }
}

/// Hashes `count` bits from bit `first` on as one byte each, 0 or 1. Without `bits`, each is 1.
fn putBits(sink: *Sink, bits: ?[*]const u8, first: usize, count: usize) void {
    var bytes: [1024]u8 = @splat(1);
    var done: usize = 0;
    while (done < count) {
        const take = @min(bytes.len, count - done);
        if (bits) |source| for (bytes[0..take], first + done..) |*byte, index| {
            byte.* = @intFromBool(bitAt(source, index));
        };
        sink.put(bytes[0..take]);
        done += take;
    }
}

/// Writes the canonical form of the value at physical index `index` of a nested
/// or flat array: `N` for a null, `T` or `F` for a boolean, `i<decimal>;` for an
/// integer, `d<16 hex digits>;` for a float (its f64 bits), `s<length>:<bytes>`
/// for a string, `{...}` for a struct or a map entry, and `[<count>:...]` for a
/// list or a map. checks/real_data.py writes the same form from PyArrow's values.
fn canonical(schema: *const arrow.Schema, array: *const arrow.Array, index: usize, sink: *Sink) !void {
    const buffers = array.buffers.?;
    if (array.n_buffers > 0 and buffers[0] != null) {
        const bits: [*]const u8 = @ptrCast(buffers[0]);
        if (!bitAt(bits, index)) return sink.put("N");
    }
    const format = std.mem.span(schema.format.?);
    var text: [64]u8 = undefined;
    if (std.mem.eql(u8, format, "+s")) {
        sink.put("{");
        for (0..@intCast(array.n_children)) |k| {
            const child = array.children.?[k];
            try canonical(schema.children.?[k], child, @as(usize, @intCast(child.offset)) + index, sink);
        }
        return sink.put("}");
    }
    if (std.mem.eql(u8, format, "+l") or std.mem.eql(u8, format, "+m")) {
        const offsets: [*]align(1) const i32 = @ptrCast(buffers[1].?);
        const start: usize = @intCast(offsets[index]);
        const end: usize = @intCast(offsets[index + 1]);
        const child = array.children.?[0];
        sink.put("[");
        sink.put(try std.fmt.bufPrint(&text, "{d}:", .{end - start}));
        for (start..end) |j| try canonical(schema.children.?[0], child, @as(usize, @intCast(child.offset)) + j, sink);
        return sink.put("]");
    }
    if (std.mem.eql(u8, format, "b")) {
        const bits: [*]const u8 = @ptrCast(buffers[1].?);
        return sink.put(if (bitAt(bits, index)) "T" else "F");
    }
    if (std.mem.eql(u8, format, "u") or std.mem.eql(u8, format, "z")) {
        const offsets: [*]align(1) const i32 = @ptrCast(buffers[1].?);
        const start: usize = @intCast(offsets[index]);
        const end: usize = @intCast(offsets[index + 1]);
        const data: [*]const u8 = @ptrCast(buffers[2].?);
        sink.put("s");
        sink.put(try std.fmt.bufPrint(&text, "{d}:", .{end - start}));
        return sink.put(data[start..end]);
    }
    const size = width(format) orelse return error.UnsupportedFormat;
    const base: [*]const u8 = @ptrCast(buffers[1].?);
    const raw = base[index * size ..][0..size];
    if (format.len != 1) return error.UnsupportedFormat;
    switch (format[0]) {
        'c' => sink.put(try std.fmt.bufPrint(&text, "i{d};", .{std.mem.readInt(i8, raw[0..][0..1], .little)})),
        'C' => sink.put(try std.fmt.bufPrint(&text, "i{d};", .{std.mem.readInt(u8, raw[0..][0..1], .little)})),
        's' => sink.put(try std.fmt.bufPrint(&text, "i{d};", .{std.mem.readInt(i16, raw[0..][0..2], .little)})),
        'S' => sink.put(try std.fmt.bufPrint(&text, "i{d};", .{std.mem.readInt(u16, raw[0..][0..2], .little)})),
        'i' => sink.put(try std.fmt.bufPrint(&text, "i{d};", .{std.mem.readInt(i32, raw[0..][0..4], .little)})),
        'I' => sink.put(try std.fmt.bufPrint(&text, "i{d};", .{std.mem.readInt(u32, raw[0..][0..4], .little)})),
        'l' => sink.put(try std.fmt.bufPrint(&text, "i{d};", .{std.mem.readInt(i64, raw[0..][0..8], .little)})),
        'L' => sink.put(try std.fmt.bufPrint(&text, "i{d};", .{std.mem.readInt(u64, raw[0..][0..8], .little)})),
        'e' => {
            const value: f64 = @floatCast(@as(f16, @bitCast(std.mem.readInt(u16, raw[0..][0..2], .little))));
            sink.put(try std.fmt.bufPrint(&text, "d{x:0>16};", .{@as(u64, @bitCast(value))}));
        },
        'f' => {
            const value: f64 = @floatCast(@as(f32, @bitCast(std.mem.readInt(u32, raw[0..][0..4], .little))));
            sink.put(try std.fmt.bufPrint(&text, "d{x:0>16};", .{@as(u64, @bitCast(value))}));
        },
        'g' => sink.put(try std.fmt.bufPrint(&text, "d{x:0>16};", .{std.mem.readInt(u64, raw[0..][0..8], .little)})),
        else => return error.UnsupportedFormat,
    }
}

/// Hashes one nested field of one batch: validity per row, and the canonical
/// form of every row, null rows included, into the values digest.
fn digestNested(schema: *const arrow.Schema, array: *const arrow.Array, field: *Field) !void {
    const length: usize = @intCast(array.length);
    const offset: usize = @intCast(array.offset);
    const validity: ?[*]const u8 = if (array.n_buffers > 0 and array.buffers.?[0] != null) @ptrCast(array.buffers.?[0]) else null;
    for (0..length) |row| {
        const index = offset + row;
        const present = if (validity) |bits| bitAt(bits, index) else true;
        field.rows += 1;
        field.validity.put(if (present) "\x01" else "\x00");
        if (!present) field.nulls += 1;
        try canonical(schema, array, index, &field.values);
    }
}

const Totals = struct { bytes: u64 = 0, sum: u64 = 0 };

/// Reads every byte of one exported buffer, as a consumer would, and counts it.
fn touch(totals: *Totals, pointer: ?*const anyopaque, len: usize) void {
    const base: [*]const u8 = @ptrCast(pointer orelse return);
    totals.bytes += len;
    // Four 64-bit lanes at a time; XOR is associative, so the lanes fold to
    // the value of one 64-bit word at a time, as the peers' consumers compute it.
    const Lanes = @Vector(4, u64);
    var lanes: Lanes = @splat(0);
    var i: usize = 0;
    // The lanes load through a vector pointer: Zig 0.17 lowers a bitcast from a
    // byte array to a vector into one load per lane.
    while (i + 32 <= len) : (i += 32) lanes ^= @as(*align(1) const Lanes, @ptrCast(base + i)).*;
    var acc: u64 = @reduce(.Xor, lanes);
    while (i + 8 <= len) : (i += 8) acc ^= std.mem.readInt(u64, base[i..][0..8], .little);
    while (i < len) : (i += 1) acc ^= base[i];
    totals.sum +%= acc;
}

/// Reads every exported buffer under one array of a batch.
fn walk(schema: *const arrow.Schema, array: *const arrow.Array, totals: *Totals) void {
    const format = std.mem.span(schema.format.?);
    const n: usize = @intCast(array.length + array.offset);
    const buffers = array.buffers.?;
    if (array.n_buffers > 0) touch(totals, buffers[0], (n + 7) / 8);
    if (array.dictionary) |dictionary| {
        touch(totals, buffers[1], n * 4);
        const entries: usize = @intCast(dictionary.length);
        touch(totals, dictionary.buffers.?[1], (entries + 1) * 4);
        const ends: [*]align(1) const i32 = @ptrCast(dictionary.buffers.?[1].?);
        touch(totals, dictionary.buffers.?[2], @intCast(ends[entries]));
        return;
    }
    if (std.mem.eql(u8, format, "vu") or std.mem.eql(u8, format, "vz")) {
        const sizes: [*]align(1) const i64 = @ptrCast(buffers[3].?);
        touch(totals, buffers[1], n * 16);
        touch(totals, buffers[2], @intCast(sizes[0]));
        touch(totals, buffers[3], 8);
        return;
    }
    if (std.mem.eql(u8, format, "b")) {
        touch(totals, buffers[1], (n + 7) / 8);
    } else if (width(format)) |w| {
        touch(totals, buffers[1], n * w);
    } else if (std.mem.eql(u8, format, "z") or std.mem.eql(u8, format, "u")) {
        const offsets: [*]align(1) const i32 = @ptrCast(buffers[1].?);
        touch(totals, buffers[1], (n + 1) * 4);
        touch(totals, buffers[2], @intCast(offsets[n]));
    } else if (std.mem.eql(u8, format, "+l") or std.mem.eql(u8, format, "+m")) {
        touch(totals, buffers[1], (n + 1) * 4);
    }
    for (0..@intCast(array.n_children)) |i| walk(schema.children.?[i], array.children.?[i], totals);
}

const Summary = struct { rows: u64 = 0, batches: u64 = 0, bytes: u64 = 0, largest: u64 = 0, sum: u64 = 0 };

/// What to read of the file, as the command line says it. Empty text means all of it.
const Choice = struct { columns: []const u8 = "", rows: []const u8 = "" };

/// The ranges of `text`, counted over the whole file, as ranges of its row groups.
fn rowRanges(allocator: std.mem.Allocator, groups: []const zparq.metadata.RowGroup, text: []const u8) !std.ArrayList(zparq.RowRange) {
    var ranges: std.ArrayList(zparq.RowRange) = .empty;
    errdefer ranges.deinit(allocator);
    var parts = std.mem.tokenizeAny(u8, text, ":,");
    var group: usize = 0;
    var start: u64 = 0;
    while (parts.next()) |part| {
        var first = try std.fmt.parseInt(u64, part, 10);
        const end = try std.fmt.parseInt(u64, parts.next() orelse return error.Usage, 10);
        while (first < end) {
            while (group < groups.len and first >= start + @as(u64, @intCast(groups[group].num_rows))) : (group += 1) start += @intCast(groups[group].num_rows);
            if (group == groups.len) return error.RowOutOfRange;
            const last = @min(end, start + @as(u64, @intCast(groups[group].num_rows)));
            try ranges.append(allocator, .{ .group = group, .start = first - start, .end = last - start });
            first = last;
        }
    }
    return ranges;
}

fn stream(allocator: std.mem.Allocator, io: std.Io, file: std.Io.File, choice: Choice, options: zparq.RecordBatchReaderOptions, digest: bool, writer: *std.Io.Writer) !void {
    var reader = try zparq.openFile(allocator, io, file, .{});
    defer reader.deinit();
    var selected: std.ArrayList(usize) = .empty;
    defer selected.deinit(allocator);
    var names = std.mem.tokenizeScalar(u8, choice.columns, ',');
    while (names.next()) |name| try selected.append(allocator, reader.fieldIndex(name) orelse return error.NoSuchField);
    std.mem.sort(usize, selected.items, {}, std.sort.asc(usize));
    var chosen = options;
    chosen.fields = selected.items;
    var ranges = try rowRanges(allocator, reader.metadata.row_groups, choice.rows);
    defer ranges.deinit(allocator);
    if (choice.rows.len > 0) {
        chosen.rows = ranges.items;
        chosen.gather = true;
    }
    const records = try zparq.RecordBatchReader.init(allocator, &reader, chosen);
    var exported = arrow.exportRecordStream(records) catch |err| {
        var failed = records;
        failed.deinit();
        return err;
    };
    defer exported.release.?(&exported);
    var schema: arrow.Schema = .{};
    if (exported.get_schema.?(&exported, &schema) != 0) return error.ArrowExportFailed;
    defer schema.release.?(&schema);

    const count: usize = @intCast(schema.n_children);
    // A digest takes 12 KiB for each field, which a timed run must not hold.
    const fields = try allocator.alloc(Field, if (digest) count else 0);
    defer allocator.free(fields);
    for (fields) |*field| field.* = .{};
    var summary: Summary = .{};
    while (true) {
        var array: arrow.Array = .{};
        if (exported.get_next.?(&exported, &array) != 0) {
            const message = if (exported.get_last_error) |f| f(&exported) else null;
            return writer.print("refused {s}\n", .{if (message) |m| std.mem.span(m) else "ArrowExportFailed"});
        }
        const release = array.release orelse break;
        defer release(&array);
        var batch: Totals = .{};
        for (0..count) |i| {
            const child = schema.children.?[i];
            if (digest) {
                if (child.n_children != 0) {
                    try digestNested(child, array.children.?[i], &fields[i]);
                } else if (child.dictionary != null) {
                    try digestDictionary(array.children.?[i], &fields[i]);
                } else if (std.mem.eql(u8, std.mem.span(child.format.?), "vu") or std.mem.eql(u8, std.mem.span(child.format.?), "vz")) {
                    try digestView(array.children.?[i], &fields[i]);
                } else {
                    try digestArray(std.mem.span(child.format.?), array.children.?[i], &fields[i]);
                }
            } else {
                walk(child, array.children.?[i], &batch);
            }
        }
        summary.largest = @max(summary.largest, batch.bytes);
        summary.bytes += batch.bytes;
        summary.sum +%= batch.sum;
        summary.rows += @intCast(array.length);
        summary.batches += 1;
    }
    try writer.print("pass rows={d} batches={d} bytes={d} largest={d} sum={x}\n", .{ summary.rows, summary.batches, summary.bytes, summary.largest, summary.sum });
    if (!digest) return;
    for (fields, 0..) |*field, i| {
        const child = schema.children.?[i];
        const validity = field.validity.finish();
        const lengths = field.lengths.finish();
        const values = field.values.finish();
        try writer.print("FIELD {d} {s} {d} {d} ", .{ i, std.mem.span(child.name.?), field.rows, field.nulls });
        try writer.print("{s} {s} {s}\n", .{ &std.fmt.bytesToHex(validity, .lower), &std.fmt.bytesToHex(lengths, .lower), &std.fmt.bytesToHex(values, .lower) });
    }
}

/// Prints the footer's length and what an open reader holds for it: its bytes and their
/// parsed form, which are F in the memory formula.
fn footerReport(allocator: std.mem.Allocator, io: std.Io, file: std.Io.File, writer: *std.Io.Writer) !void {
    var reader = try zparq.openFile(allocator, io, file, .{});
    defer reader.deinit();
    try writer.print("footer_bytes={d} held_bytes={d}\n", .{ reader.footer_len, reader.arena.queryCapacity() });
}

/// `args[0]` is the command name; the options and operands follow it.
pub fn run(init: std.process.Init, args: []const []const u8) !void {
    const allocator = init.gpa;
    const io = init.io;
    var digest = false;
    var footer_only = false;
    var decode_budget: ?usize = null;
    var repeat: usize = 1;
    var choice: Choice = .{};
    var dictionary: []usize = &.{};
    var views: []usize = &.{};
    var path: ?[]const u8 = null;
    var index: usize = 1;
    while (index < args.len) : (index += 1) {
        if (std.mem.eql(u8, args[index], "--digest")) {
            digest = true;
        } else if (std.mem.eql(u8, args[index], "--footer")) {
            footer_only = true;
        } else if (std.mem.eql(u8, args[index], "--columns")) {
            index += 1;
            if (index >= args.len) return error.Usage;
            choice.columns = args[index];
        } else if (std.mem.eql(u8, args[index], "--rows")) {
            index += 1;
            if (index >= args.len) return error.Usage;
            choice.rows = args[index];
        } else if (std.mem.eql(u8, args[index], "--decode-budget")) {
            index += 1;
            if (index >= args.len) return error.Usage;
            decode_budget = try std.fmt.parseInt(usize, args[index], 10);
        } else if (std.mem.eql(u8, args[index], "--repeat")) {
            index += 1;
            if (index >= args.len) return error.Usage;
            repeat = try std.fmt.parseInt(usize, args[index], 10);
            if (repeat == 0) return error.Usage;
        } else if (std.mem.eql(u8, args[index], "--dictionary")) {
            index += 1;
            if (index >= args.len) return error.Usage;
            var fields: std.ArrayList(usize) = .empty;
            var parts = std.mem.splitScalar(u8, args[index], ',');
            while (parts.next()) |part| try fields.append(init.arena.allocator(), try std.fmt.parseInt(usize, part, 10));
            dictionary = fields.items;
        } else if (std.mem.eql(u8, args[index], "--views")) {
            index += 1;
            if (index >= args.len) return error.Usage;
            var fields: std.ArrayList(usize) = .empty;
            var parts = std.mem.splitScalar(u8, args[index], ',');
            while (parts.next()) |part| try fields.append(init.arena.allocator(), try std.fmt.parseInt(usize, part, 10));
            views = fields.items;
        } else {
            path = args[index];
        }
    }
    const file_path = path orelse return error.Usage;
    var options: zparq.RecordBatchReaderOptions = .{ .dictionary_fields = dictionary, .view_fields = views };
    if (decode_budget) |budget| options.max_decode_bytes = budget;

    const file = try std.Io.Dir.cwd().openFile(io, file_path, .{});
    defer file.close(io);
    var buffer: [4096]u8 = undefined;
    var output = std.Io.File.stdout().writerStreaming(io, &buffer);
    const writer = &output.interface;
    if (footer_only) {
        try footerReport(allocator, io, file, writer);
    } else {
        // Earlier repeats stream the same bytes and reach the same outcome, which
        // the last stream reports, so their own output is discarded.
        var discard_buffer: [64]u8 = undefined;
        var discard = std.Io.Writer.Discarding.init(&discard_buffer);
        for (1..repeat) |_| stream(allocator, io, file, choice, options, digest, &discard.writer) catch {};
        stream(allocator, io, file, choice, options, digest, writer) catch |err| {
            try writer.print("refused {s}\n", .{@errorName(err)});
        };
    }
    try writer.flush();
}
