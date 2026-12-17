//! The in-process checks of whole files. Each prints a line for every file, `pass`, `skip`, or
//! `FAIL`, and what it counted.
//!
//! `leaks` and `corrupt` read a file on every public path. An error of a read is one of its right
//! answers, because they are about memory: only a failed allocation ends a run, and no run may
//! leak, free what it does not hold, or crash. A sweep is split between processes by its parts.
//! A skipped file was not checked, so it makes the run incomplete.

const std = @import("std");
const zparq = @import("zparq");

const support = @import("support.zig");
const Ledger = @import("ledger.zig").Ledger;

const Allocator = std.mem.Allocator;
const FailingAllocator = std.testing.FailingAllocator;
const Io = std.Io;
const RecordBatchReader = zparq.RecordBatchReader;
const RecordOptions = zparq.RecordBatchReaderOptions;
const ipc = zparq.ipc;
const no_limit = std.math.maxInt(usize);

pub const commands = [_]support.Command{
    .{ .name = "leaks", .run = over(leaks), .usage =
    \\[--max-failures N] [--part K/N] [--forced-leak] FILE...
    \\  reads each file on every path, and again with each allocation failing in turn, up to N
    \\  of them. With --forced-leak, each read keeps some memory, which the check must see
    },
    .{ .name = "corrupt", .run = over(corrupt), .usage =
    \\[--max-offsets N] [--part K/N] FILE...
    \\  reads each file on every path with each of its bytes flipped in turn, up to N of them
    },
    .{ .name = "sources", .run = over(sources), .usage =
    \\FILE...
    \\  a file must read the same from memory and by positional reads, or fail the same
    },
    .{ .name = "allocators", .run = runAllocators, .usage =
    \\FILE...
    \\  a file must read and be written again with other allocators as with that of libc
    },
    .{ .name = "single-stream", .run = over(singleStream), .usage =
    \\FILE...
    \\  one stream over every field must read a file that every column reads by itself
    },
    .{ .name = "stats", .run = over(stats), .usage =
    \\FILE...
    \\  the NaN values of each column chunk must be as many as its statistics say
    },
};

const Options = struct {
    max_failures: usize = 2000,
    max_offsets: usize = 2000,
    part: support.Part = .{},
    forced_leak: bool = false,
};

const Outcome = enum { pass, skip, FAIL };

const File = struct {
    gpa: Allocator,
    io: Io,
    out: *Io.Writer,
    options: Options,
    path: []const u8,
    bytes: []const u8,
    handle: Io.File,

    fn say(file: File, outcome: Outcome, comptime format: []const u8, args: anytype) !Outcome {
        try file.out.print("{t}\t{s}\t" ++ format ++ "\n", .{ outcome, file.path } ++ args);
        return outcome;
    }
};

fn over(comptime check: fn (File) anyerror!Outcome) fn (std.process.Init, *support.Arguments, *Io.Writer) anyerror!u8 {
    return struct {
        fn run(init: std.process.Init, args: *support.Arguments, out: *Io.Writer) anyerror!u8 {
            const options = try args.options(Options);
            if (args.rest.len == 0) try out.writeAll("skip\tno file\n");
            var seen: std.EnumSet(Outcome) = .empty;
            while (args.next()) |path| {
                const handle = try Io.Dir.cwd().openFile(init.io, path, .{});
                defer handle.close(init.io);
                const bytes = try Io.Dir.cwd().readFileAlloc(init.io, path, init.gpa, .unlimited);
                defer init.gpa.free(bytes);
                seen.insert(try check(.{ .gpa = init.gpa, .io = init.io, .out = out, .options = options, .path = path, .bytes = bytes, .handle = handle }));
                try out.flush();
            }
            return if (seen.contains(.FAIL)) 1 else if (seen.contains(.skip) or !seen.contains(.pass)) 3 else 0;
        }
    }.run;
}

// --- Read paths ---

const Source = enum { buffer, file };

const single_rows = 200;

fn readEverything(gpa: Allocator, file: File, source: Source, options: zparq.ReaderOptions) error{OutOfMemory}!usize {
    if (file.options.forced_leak) _ = try gpa.alloc(u8, 16);
    const opened = if (source == .file) zparq.openFile(gpa, file.io, file.handle, options) else zparq.openBuffer(gpa, file.bytes, options);
    var reader = opened catch |err| {
        try tolerate(err);
        return 0;
    };
    defer reader.deinit();
    const groups = reader.metadata.row_groups.len;
    const columns = reader.metadata.columns.len;
    const fields = if (reader.metadata.schema.len > 0) reader.metadata.schema[0].num_children else 0;

    var read: usize = 0;
    var batch: zparq.ColumnChunk = .{};
    defer batch.deinit(gpa);
    var moving: ?zparq.ColumnCursor = null;
    defer if (moving) |*cursor| cursor.deinit();
    for (0..groups) |group| {
        for (0..columns) |column| {
            for ([_]zparq.Layout{ .dense, .spaced }) |layout| {
                if (reader.readColumnInto(gpa, group, column, .{ .layout = layout }, &batch)) read += @intFromBool(layout == .spaced) else |err| try tolerate(err);
            }
            try tolerate(readBatches(&reader, group, column));
            try tolerate(copyBatches(gpa, &reader, &moving, group, column));
        }
        try tolerate(readGroup(zparq.readRowGroup(gpa, &reader, group)));
        for (0..fields) |field| try tolerate(readGroup(zparq.readRowGroupFields(gpa, &reader, group, &.{field})));
        if (group + 1 == groups) try tolerate(readRecords(gpa, &reader, .{ .row_groups = &.{group} }, no_limit));
    }
    if (groups > 0) for (0..columns) |column| try tolerate(exportAndImport(gpa, &reader, column));

    const defaults: RecordOptions = .{};
    const stored = @min(defaults.max_stored_page_bytes, options.max_uncompressed_page_bytes);
    try tolerate(readRecords(gpa, &reader, .{ .max_stored_page_bytes = stored }, no_limit));
    try tolerate(readRecords(gpa, &reader, .{ .max_stored_page_bytes = stored, .max_rows = 1 }, single_rows));
    try tolerate(readStream(RecordBatchReader.init(gpa, &reader, .{ .max_rows = 1 }), single_rows));
    for (0..fields) |field| {
        try tolerate(readStream(RecordBatchReader.init(gpa, &reader, .{ .dictionary_fields = &.{field} }), no_limit));
        try tolerate(readStream(RecordBatchReader.init(gpa, &reader, .{ .view_fields = &.{field} }), no_limit));
        for ([_]zparq.predicate.Literal{ .{ .signed = 1 }, .{ .unsigned = 1 }, .{ .float = 0.5 }, .{ .bytes = "m" } }) |literal| {
            try tolerate(readRecords(gpa, &reader, .{ .filter = &.{.{ .field = field, .op = .{ .gt = literal } }} }, no_limit));
        }
    }
    try tolerate(writeAndRead(gpa, &reader, ipc.StreamWriter, .{}));
    try tolerate(writeAndRead(gpa, &reader, ipc.FileWriter, .{ .compression = .zstd }));
    try tolerate(writeAndRead(gpa, &reader, ipc.StreamWriter, .{ .compression = .lz4_frame }));
    try tolerate(writeAndRead(gpa, &reader, zparq.writer.RecordWriter, .{}));
    return read;
}

fn tolerate(result: anyerror!void) error{OutOfMemory}!void {
    result catch |err| if (err == error.OutOfMemory) return error.OutOfMemory;
}

fn readBatches(reader: *const zparq.Reader, group: usize, column: usize) !void {
    var cursor: zparq.ColumnCursor = try .init(reader, group, column, .{});
    defer cursor.deinit();
    while (try cursor.next()) |_| {}
}

fn copyBatches(gpa: Allocator, reader: *const zparq.Reader, moving: *?zparq.ColumnCursor, group: usize, column: usize) !void {
    if (moving.*) |*cursor| try cursor.select(group, column) else moving.* = try .init(reader, group, column, .{});
    while (try moving.*.?.next()) |view| {
        var copy = try view.copy(gpa);
        copy.deinit(gpa);
    }
}

fn readGroup(read: anytype) !void {
    var group = try read;
    group.deinit();
}

fn readRecords(gpa: Allocator, reader: *const zparq.Reader, options: RecordOptions, most: usize) !void {
    var stream: RecordBatchReader = try .init(gpa, reader, options);
    defer stream.deinit();
    for (0..most) |_| _ = try stream.next() orelse break;
}

fn readStream(opened: anytype, most: usize) !void {
    var stream = try support.streamOf(try opened);
    defer stream.release.?(&stream);
    for (0..most) |_| {
        var array: zparq.arrow.Array = .{};
        if (stream.get_next.?(&stream, &array) != 0) return error.StreamFailed;
        const release = array.release orelse break;
        release(&array);
    }
}

fn exportAndImport(gpa: Allocator, reader: *zparq.Reader, column: usize) !void {
    var batch = try reader.readColumn(gpa, 0, column, .{});
    defer batch.deinit(gpa);
    var exported = try zparq.arrow.exportBatch(gpa, &batch, "value");
    defer exported.deinit();
    var copy = try zparq.arrow.importArray(gpa, &exported.array, &exported.schema);
    copy.deinit(gpa);
}

fn Settings(comptime Writer: type) type {
    return if (Writer == zparq.writer.RecordWriter) zparq.writer.RecordWriterOptions else ipc.WriterOptions;
}

fn writeAndRead(gpa: Allocator, reader: *const zparq.Reader, comptime Writer: type, options: Settings(Writer)) !void {
    var source = try support.streamOf(try RecordBatchReader.init(gpa, reader, .{}));
    defer source.release.?(&source);
    var schema = try support.schemaOf(&source);
    defer schema.release.?(&schema);
    var output: Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var writer: Writer = try .init(gpa, &output.writer, &schema, options);
    defer writer.deinit();
    try writer.writeStream(&source);
    try writer.finish();

    var input: Io.Reader = .fixed(output.written());
    switch (Writer) {
        ipc.StreamWriter => try readStream(ipc.StreamReader.init(gpa, &input, .{}), no_limit),
        ipc.FileWriter => try readStream(ipc.FileReader.openBuffer(gpa, output.written(), .{}), no_limit),
        else => {
            var written = try zparq.openBuffer(gpa, output.written(), .{});
            defer written.deinit();
            try readRecords(gpa, &written, .{}, no_limit);
        },
    }
}

// --- Memory ---

const both = [_]Source{ .buffer, .file };

fn leaks(file: File) !Outcome {
    var ledger: Ledger = .{};
    defer ledger.deinit();
    var allocations: usize = 0;
    for (both) |source| {
        var counting: FailingAllocator = .init(ledger.allocator(), .{});
        _ = try readEverything(counting.allocator(), file, source, .{});
        if (!ledger.settle()) return file.say(.FAIL, "leak or wrong free reading from the {t}", .{source});
        allocations = @max(allocations, counting.allocations);
    }
    const small_decode_bytes = 1024;
    if (file.options.part.index == 0) for (both) |source| for ([_]zparq.ReaderOptions{ .{}, .{ .max_decode_bytes = small_decode_bytes } }) |options| {
        var unmapping: std.heap.DebugAllocator(.{}) = .init;
        _ = try readEverything(unmapping.allocator(), file, source, options);
        if (unmapping.deinit() == .leak) return file.say(.FAIL, "leak reading from the {t} with a decode limit of {?d}", .{ source, options.max_decode_bytes });
    };
    const points = @min(allocations, file.options.max_failures);
    var tried: usize = 0;
    for (0..points) |point| {
        if (!file.options.part.has(point)) continue;
        tried += 1;
        const failing_at = failurePoint(point, points, allocations);
        for (both) |source| {
            var failing: FailingAllocator = .init(ledger.allocator(), .{ .fail_index = failing_at });
            _ = readEverything(failing.allocator(), file, source, .{}) catch {};
            if (!ledger.settle()) return file.say(.FAIL, "leak or wrong free after failing allocation {d} reading from the {t}", .{ failing_at, source });
        }
    }
    return file.say(.pass, "allocations={d} failure_points={d}", .{ allocations, tried });
}

fn failurePoint(point: usize, points: usize, allocations: usize) usize {
    return (point + 1) * allocations / points - 1;
}

fn corrupt(file: File) !Outcome {
    const size = file.bytes.len;
    const trailer = 8;
    const magic = 4;
    if (size < trailer + magic) return file.say(.skip, "too short to have pages", .{});
    const footer: usize = std.mem.readInt(u32, file.bytes[size - trailer ..][0..4], .little);
    if (footer >= size - trailer - magic) return file.say(.skip, "no pages before its footer", .{});
    const damaged = try file.gpa.dupe(u8, file.bytes);
    defer file.gpa.free(damaged);
    var copy = file;
    copy.bytes = damaged;
    var ledger: Ledger = .{};
    defer ledger.deinit();
    const offsets = @min(size, file.options.max_offsets);
    var flipped: usize = 0;
    var read: usize = 0;
    for (0..offsets) |i| {
        if (!file.options.part.has(i)) continue;
        flipped += 1;
        const offset = i * size / offsets;
        damaged[offset] ^= 0xff;
        defer damaged[offset] ^= 0xff;
        for ([_]zparq.ReaderOptions{ .{}, .{ .verify_checksums = false, .max_decode_bytes = 1 << 20, .max_uncompressed_page_bytes = 1 << 20 } }) |options| {
            read += try readEverything(ledger.allocator(), copy, .buffer, options);
            if (!ledger.settle()) return file.say(.FAIL, "leak or wrong free after flipping byte {d}", .{offset});
        }
    }
    return file.say(.pass, "offsets={d} decoded_columns={d}", .{ flipped, read });
}

fn runAllocators(init: std.process.Init, args: *support.Arguments, out: *Io.Writer) !u8 {
    const bytes = try growingPages(init.gpa);
    defer init.gpa.free(bytes);
    const table: File = .{ .gpa = init.gpa, .io = init.io, .out = out, .options = .{}, .path = "(pages that grow)", .bytes = bytes, .handle = undefined };
    if (try compareAllocators(table, &.{}) == .FAIL) return 1;
    return over(allocators)(init, args, out);
}

fn allocators(file: File) !Outcome {
    return compareAllocators(file, &both);
}

fn compareAllocators(file: File, read_from: []const Source) !Outcome {
    const libc = std.heap.c_allocator;
    const expected = rewritten(libc, file.bytes);
    defer if (expected) |bytes| libc.free(bytes) else |_| {};
    var columns: usize = 0;
    for (read_from) |source| columns += try readEverything(libc, file, source, .{});
    for (std.enums.values(enum { page, multi_threaded, arena })) |other| {
        var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
        defer arena.deinit();
        const allocator = switch (other) {
            .page => std.heap.page_allocator,
            .multi_threaded => std.heap.smp_allocator,
            .arena => arena.allocator(),
        };
        const written = rewritten(allocator, file.bytes);
        defer if (written) |bytes| allocator.free(bytes) else |_| {};
        if (errorOf(written) != errorOf(expected) or !std.mem.eql(u8, bytesOf(written), bytesOf(expected))) return file.say(.FAIL, "written otherwise than with libc's allocator: {t}", .{other});
        var read: usize = 0;
        for (read_from) |source| read += try readEverything(allocator, file, source, .{});
        if (read != columns) return file.say(.FAIL, "{d} columns read, and {d} with libc's allocator: {t}", .{ read, columns, other });
    }
    return file.say(.pass, "columns={d} written={d}", .{ columns, bytesOf(expected).len });
}

fn bytesOf(written: anyerror![]const u8) []const u8 {
    return written catch &.{};
}

fn rewritten(gpa: Allocator, bytes: []const u8) ![]const u8 {
    var reader = try zparq.openBuffer(gpa, bytes, .{});
    defer reader.deinit();
    var records: RecordBatchReader = try .init(gpa, &reader, .{});
    defer records.deinit();
    var schema = try records.arrowSchema();
    defer schema.release.?(&schema);
    var output: Io.Writer.Allocating = .init(gpa);
    errdefer output.deinit();
    var writer: zparq.writer.RecordWriter = try .init(gpa, &output.writer, &schema, .{ .writer = .{ .compression = .snappy, .dictionary = .all } });
    defer writer.deinit();
    while (try records.nextArray()) |next| {
        var array = next;
        defer array.release.?(&array);
        try writer.writeArray(&array);
    }
    try writer.finish();
    return output.toOwnedSlice();
}

fn growingPages(gpa: Allocator) ![]const u8 {
    var output: Io.Writer.Allocating = .init(gpa);
    errdefer output.deinit();
    const fields = [_]zparq.writer.Field{
        .{ .name = "number", .physical_type = .int64, .nullable = false },
        .{ .name = "text", .physical_type = .byte_array, .nullable = false },
    };
    var writer: zparq.writer.Writer = try .init(gpa, &output.writer, &fields, .{ .compression = .snappy, .max_page_rows = 1 << 24, .max_page_bytes = 1 << 28 });
    defer writer.deinit();
    for ([_]usize{ 100_000, 600_000, 1_000_000 }) |rows| {
        var numbers: zparq.ColumnChunk = .{ .physical_type = .int64, .len = rows, .value_count = rows, .row_count = rows };
        defer numbers.deinit(gpa);
        var texts: zparq.ColumnChunk = .{ .physical_type = .byte_array, .len = rows, .value_count = rows, .row_count = rows };
        defer texts.deinit(gpa);
        try texts.offsets.append(gpa, 0);
        for (0..rows) |row| {
            try numbers.value_bytes.appendSlice(gpa, std.mem.asBytes(&@as(i64, @intCast(row * row % 1_000_003))));
            try texts.bytes.print(gpa, "row {d}", .{row % 1000});
            try texts.offsets.append(gpa, @intCast(texts.bytes.items.len));
        }
        try writer.beginRowGroup(rows);
        for ([_]*zparq.ColumnChunk{ &numbers, &texts }) |batch| {
            try writer.appendColumn(.{ .batch = batch, .offset = 0, .len = rows });
            try writer.endColumn();
        }
    }
    try writer.finish();
    return output.toOwnedSlice();
}

// --- Agreement ---

fn errorOf(result: anytype) ?anyerror {
    return if (result) |_| null else |err| err;
}

fn sources(file: File) !Outcome {
    var in_memory = zparq.openBuffer(file.gpa, file.bytes, .{});
    defer if (in_memory) |*reader| reader.deinit() else |_| {};
    var on_disk = zparq.openFile(file.gpa, file.io, file.handle, .{});
    defer if (on_disk) |*reader| reader.deinit() else |_| {};
    if (errorOf(in_memory) != errorOf(on_disk)) return file.say(.FAIL, "opened from the buffer: {?t}, from the file: {?t}", .{ errorOf(in_memory), errorOf(on_disk) });
    const a = if (in_memory) |*reader| reader else |err| return file.say(.pass, "refused by both: {t}", .{err});
    const b = if (on_disk) |*reader| reader else |_| unreachable;

    var from_a: zparq.ColumnChunk = .{};
    defer from_a.deinit(file.gpa);
    var from_b: zparq.ColumnChunk = .{};
    defer from_b.deinit(file.gpa);
    var chunks: usize = 0;
    for (0..a.metadata.row_groups.len) |group| for (0..a.metadata.columns.len) |column| for ([_]zparq.Layout{ .dense, .spaced }) |layout| {
        const first = errorOf(a.readColumnInto(file.gpa, group, column, .{ .layout = layout }, &from_a));
        const second = errorOf(b.readColumnInto(file.gpa, group, column, .{ .layout = layout }, &from_b));
        if (first != second or (first == null and !sameBatch(&from_a, &from_b)))
            return file.say(.FAIL, "column {d} of group {d}, {t}, differs: {?t} from the buffer, {?t} from the file", .{ column, group, layout, first, second });
        chunks += 1;
    };
    var batches: usize = 0;
    for ([_]RecordOptions{ .{}, .{ .max_rows = 1 } }) |options| {
        batches += try sameRecords(file.gpa, a, b, options) orelse return file.say(.FAIL, "records differ in batches of up to {d} rows", .{options.max_rows});
    }
    return file.say(.pass, "batches={d} record_batches={d}", .{ chunks, batches });
}

fn sameRecords(gpa: Allocator, a: *const zparq.Reader, b: *const zparq.Reader, options: RecordOptions) !?usize {
    var from_a = RecordBatchReader.init(gpa, a, options);
    defer if (from_a) |*stream| stream.deinit() else |_| {};
    var from_b = RecordBatchReader.init(gpa, b, options);
    defer if (from_b) |*stream| stream.deinit() else |_| {};
    if (errorOf(from_a) != errorOf(from_b)) return null;
    const stream_a = if (from_a) |*stream| stream else |_| return 0;
    const stream_b = if (from_b) |*stream| stream else |_| return 0;
    var batches: usize = 0;
    while (true) : (batches += 1) {
        const next_a = stream_a.next();
        const next_b = stream_b.next();
        if (errorOf(next_a) != errorOf(next_b)) return null;
        const x = next_a catch return batches;
        const y = next_b catch return batches;
        if (x == null and y == null) return batches;
        if (x == null or y == null or x.?.rows != y.?.rows or x.?.columns.len != y.?.columns.len) return null;
        for (x.?.columns, y.?.columns) |view, other| if (!sameView(view, other)) return null;
    }
}

fn sameView(a: zparq.ColumnView, b: zparq.ColumnView) bool {
    if (a.batch.max_repetition_level > 0) return sameBatch(a.batch, b.batch);
    return a.len == b.len and a.batch.physical_type == b.batch.physical_type and sameValues(a.batch, a.offset, b.batch, b.offset, a.len);
}

fn sameBatch(a: *const zparq.ColumnChunk, b: *const zparq.ColumnChunk) bool {
    return a.physical_type == b.physical_type and a.len == b.len and a.nullCount() == b.nullCount() and a.valueCount() == b.valueCount() and
        std.mem.eql(u16, a.definitionLevels() orelse &.{}, b.definitionLevels() orelse &.{}) and
        std.mem.eql(u16, a.repetitionLevels() orelse &.{}, b.repetitionLevels() orelse &.{}) and
        sameValues(a, 0, b, 0, a.valueCount());
}

fn sameValues(a: *const zparq.ColumnChunk, first_a: usize, b: *const zparq.ColumnChunk, first_b: usize, count: usize) bool {
    return for (first_a..first_a + count, first_b..) |i, j| {
        if (a.isNull(i) != b.isNull(j)) break false;
        if (!a.isNull(i) and !std.mem.eql(u8, support.valueOf(a, i), support.valueOf(b, j))) break false;
    } else true;
}

fn singleStream(file: File) !Outcome {
    var reader = zparq.openBuffer(file.gpa, file.bytes, .{}) catch |err| return file.say(.pass, "not opened: {t}", .{err});
    defer reader.deinit();
    readRecords(file.gpa, &reader, .{}, no_limit) catch |err| {
        var batch: zparq.ColumnChunk = .{};
        defer batch.deinit(file.gpa);
        for (0..reader.metadata.row_groups.len) |group| for (0..reader.metadata.columns.len) |column| {
            reader.readColumnInto(file.gpa, group, column, .{}, &batch) catch return file.say(.pass, "one stream over every field fails ({t}), and so does a column", .{err});
        };
        return file.say(.FAIL, "one stream over every field fails ({t}), but every column reads by itself", .{err});
    };
    return file.say(.pass, "one stream reads every field", .{});
}

fn stats(file: File) !Outcome {
    var reader = zparq.openBuffer(file.gpa, file.bytes, .{}) catch return file.say(.skip, "not opened", .{});
    defer reader.deinit();
    var batch: zparq.ColumnChunk = .{};
    defer batch.deinit(file.gpa);
    var chunks: usize = 0;
    var nans: usize = 0;
    for (reader.metadata.row_groups, 0..) |group, g| for (group.columns, 0..) |chunk, column| {
        const statistics = chunk.statistics orelse continue;
        const stated = statistics.nan_count orelse continue;
        try reader.readColumnInto(file.gpa, g, column, .{ .layout = .dense }, &batch);
        const found = countNans(&batch);
        if (found != stated) return file.say(.FAIL, "column {d} of group {d} has {d} NaN values, and states {d}", .{ column, g, found, stated });
        chunks += 1;
        nans += found;
    };
    if (chunks == 0) return file.say(.skip, "no column chunk states its NaN values", .{});
    return file.say(.pass, "chunks={d} nans={d}", .{ chunks, nans });
}

fn countNans(batch: *const zparq.ColumnChunk) usize {
    var count: usize = 0;
    switch (batch.physical_type) {
        inline .float, .double, .fixed_len_byte_array => |physical| {
            const Float = switch (physical) {
                .float => f32,
                .double => f64,
                else => f16,
            };
            for (std.mem.bytesAsSlice(Float, batch.valueBytes()[0 .. batch.valueCount() * @sizeOf(Float)])) |value| count += @intFromBool(std.math.isNan(value));
        },
        else => unreachable,
    }
    return count;
}

// --- Tests ---

test "[unit] - [files]: a check without a file is incomplete, not a pass" {
    var nowhere: Io.Writer.Discarding = .init(&.{});
    var none: support.Arguments = .{ .arena = std.testing.failing_allocator, .rest = &.{} };
    try std.testing.expectEqual(3, try over(leaks)(undefined, &none, &nowhere.writer));
}

test "[unit] - [part]: a sweep's parts have each case once" {
    try std.testing.expectEqual(null, support.Part.parse("2/2"));
    try std.testing.expectEqual(null, support.Part.parse("0/0"));
    try std.testing.expectEqual(null, support.Part.parse("1"));
    for (0..10) |case| {
        var owners: usize = 0;
        for ([_][]const u8{ "0/3", "1/3", "2/3" }) |part| owners += @intFromBool(support.Part.parse(part).?.has(case));
        try std.testing.expectEqual(1, owners);
    }
}

test "[unit] - [leaks]: the failure points rise, and the last is the last allocation" {
    for (1..200) |allocations| for (1..allocations + 1) |points| {
        var previous: ?usize = null;
        for (0..points) |point| {
            const at = failurePoint(point, points, allocations);
            if (previous) |before| try std.testing.expect(at > before);
            previous = at;
        }
        try std.testing.expectEqual(allocations - 1, previous.?);
    };
}

test "[unit] - [sources]: another value in a view is a difference" {
    var first: zparq.ColumnChunk = .{ .physical_type = .int32, .len = 2, .value_count = 2, .row_count = 2 };
    defer first.deinit(std.testing.allocator);
    try first.value_bytes.appendSlice(std.testing.allocator, std.mem.sliceAsBytes(&[_]i32{ 1, 2 }));
    var second: zparq.ColumnChunk = .{ .physical_type = .int32, .len = 2, .value_count = 2, .row_count = 2 };
    defer second.deinit(std.testing.allocator);
    try second.value_bytes.appendSlice(std.testing.allocator, std.mem.sliceAsBytes(&[_]i32{ 1, 3 }));
    const whole: zparq.ColumnView = .{ .batch = &first, .offset = 0, .len = 2 };
    try std.testing.expect(sameView(whole, whole));
    try std.testing.expect(!sameView(whole, .{ .batch = &second, .offset = 0, .len = 2 }));
    try std.testing.expect(sameView(.{ .batch = &first, .offset = 0, .len = 1 }, .{ .batch = &second, .offset = 0, .len = 1 }));
}

test "[unit] - [stats]: infinities are no NaN values, in any width" {
    inline for (.{ f16, f32, f64 }, .{ .fixed_len_byte_array, .float, .double }) |Float, physical| {
        const values = [_]Float{ std.math.nan(Float), std.math.inf(Float), -std.math.nan(Float), -std.math.inf(Float), 1.5 };
        var batch: zparq.ColumnChunk = .{ .physical_type = physical, .value_count = values.len };
        defer batch.deinit(std.testing.allocator);
        try batch.value_bytes.appendSlice(std.testing.allocator, std.mem.sliceAsBytes(&values));
        try std.testing.expectEqual(2, countNans(&batch));
    }
}
