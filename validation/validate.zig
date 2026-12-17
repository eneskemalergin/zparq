//! The in-process checks of whole files. Each prints a line for every file, `pass`, `skip`, or
//! `FAIL`, and what it counted, and at last how many files there were.
//!
//! `leaks` and `corrupt` read a file on every public path. An error of a read is one of its right
//! answers, because they are about memory: only a failed allocation ends a run, and no run may
//! leak, free what it does not hold, or crash. A sweep is split between processes by its parts.
//! A skipped file was not checked, so it makes the run incomplete.

const std = @import("std");
const zparq = @import("zparq");

const support = @import("support.zig");
const Ledger = @import("ledger.zig").Ledger;
const Places = @import("ledger.zig").Places;

const Allocator = std.mem.Allocator;
const FailingAllocator = std.testing.FailingAllocator;
const Io = std.Io;
const RecordBatchReader = zparq.RecordBatchReader;
const RecordOptions = zparq.RecordBatchReaderOptions;
const ipc = zparq.ipc;
const predicate = zparq.predicate;
const no_limit = std.math.maxInt(usize);

pub const commands = [_]support.Command{
    .{ .name = "leaks", .run = over(leaks), .usage =
    \\[--part K/N] [--forced-leak] FILE...
    \\  reads each file on every path, and again for each call stack that allocates and that no
    \\  earlier file had, with its first allocation failing, and with its last one. With
    \\  --forced-leak, each read keeps some memory, which the check must see
    },
    .{ .name = "corrupt", .run = over(corrupt), .usage =
    \\[--max-offsets N] [--seed S] [--part K/N] FILE...
    \\  reads each file on every path with each of its bytes flipped in turn, or with N of them,
    \\  which S moves
    },
    .{ .name = "paths", .run = over(paths), .usage =
    \\FILE...
    \\  every path, from memory and from the file, must read what whole columns hold, or fail as
    \\  they do. The paths are cursors and records, in batches of any size
    },
    .{ .name = "filter", .run = filter, .usage =
    \\FILE FILTER...
    \\  reads each row group under each filter. The rows must be those of whole columns. Prints where
    \\  they are, as FILTER GROUP START END. The terms of a filter are joined by commas, and each is
    \\  FIELD is_null, is_not_null, eq V, lt V, le V, gt V, ge V, or between V V. FIELD is the number
    \\  of a top-level field, and V is as i-5, u5, f0.5, or, for the bytes of "ab", x6162
    },
    .{ .name = "allocators", .run = runAllocators, .usage =
    \\FILE...
    \\  a file must read and be written again with other allocators as with that of libc
    },
};

const Options = struct {
    max_offsets: usize = 2000,
    seed: usize = 0,
    part: support.Part = .{},
    forced_leak: bool = false,
};

const Outcome = enum { pass, skip, FAIL };

const File = struct {
    gpa: Allocator,
    io: Io,
    out: *Io.Writer,
    options: Options,
    places: *Places.Known,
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
            var places: Places.Known = .empty;
            var seen: std.EnumArray(Outcome, usize) = .initFill(0);
            while (args.next()) |path| {
                const handle = try Io.Dir.cwd().openFile(init.io, path, .{});
                defer handle.close(init.io);
                const bytes = try Io.Dir.cwd().readFileAlloc(init.io, path, init.gpa, .unlimited);
                defer init.gpa.free(bytes);
                seen.getPtr(try check(.{ .gpa = init.gpa, .io = init.io, .out = out, .options = options, .places = &places, .path = path, .bytes = bytes, .handle = handle })).* += 1;
                try out.flush();
            }
            const failed, const skipped, const passed = .{ seen.get(.FAIL), seen.get(.skip), seen.get(.pass) };
            try out.print("files={d} skipped={d} failures={d}\n", .{ passed + skipped + failed, skipped, failed });
            return if (failed > 0) 1 else if (skipped > 0 or passed == 0) 3 else 0;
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
    const small_decode_bytes = 1024;
    if (file.options.part.index == 0) for (both) |source| for ([_]zparq.ReaderOptions{ .{}, .{ .max_decode_bytes = small_decode_bytes } }) |options| {
        var unmapping: std.heap.DebugAllocator(.{}) = .init;
        _ = try readEverything(unmapping.allocator(), file, source, options);
        if (unmapping.deinit() == .leak) return file.say(.FAIL, "leak reading from the {t} with a decode limit of {?d}", .{ source, options.max_decode_bytes });
    };
    var allocations: usize = 0;
    var failures: usize = 0;
    for (both) |source| {
        var places: Places = .{ .child = ledger.allocator(), .known = file.places };
        defer places.deinit();
        _ = try readEverything(places.allocator(), file, source, .{});
        if (!ledger.settle()) return file.say(.FAIL, "leak or wrong free reading from the {t}", .{source});
        allocations += places.count;
        for (0..places.found.count()) |number| {
            const occasions = places.takeNew(number) orelse continue;
            if (!file.options.part.has(number)) continue;
            for ([_]usize{ occasions.first, occasions.last }) |failing_at| {
                var failing: FailingAllocator = .init(ledger.allocator(), .{ .fail_index = failing_at });
                _ = readEverything(failing.allocator(), file, source, .{}) catch {};
                if (!ledger.settle()) return file.say(.FAIL, "leak or wrong free after failing allocation {d} reading from the {t}", .{ failing_at, source });
                failures += 1;
                if (occasions.first == occasions.last) break;
            }
        }
    }
    return file.say(.pass, "allocations={d} failures={d}", .{ allocations, failures });
}

fn spread(point: usize, points: usize, size: usize, seed: usize) usize {
    return (point * size + seed % size) / points;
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
        const offset = spread(i, offsets, size, file.options.seed);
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
    var places: Places.Known = .empty;
    const table: File = .{ .gpa = init.gpa, .io = init.io, .out = out, .options = .{}, .places = &places, .path = "(pages that grow)", .bytes = bytes, .handle = undefined };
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

fn paths(file: File) !Outcome {
    var in_memory = zparq.openBuffer(file.gpa, file.bytes, .{});
    defer if (in_memory) |*reader| reader.deinit() else |_| {};
    var on_disk = zparq.openFile(file.gpa, file.io, file.handle, .{});
    defer if (on_disk) |*reader| reader.deinit() else |_| {};
    if (errorOf(in_memory) != errorOf(on_disk)) return file.say(.FAIL, "opened from the buffer: {?t}, from the file: {?t}", .{ errorOf(in_memory), errorOf(on_disk) });
    const readers = [_]*zparq.Reader{
        if (in_memory) |*reader| reader else |err| return file.say(.pass, "refused by both: {t}", .{err}),
        if (on_disk) |*reader| reader else |_| unreachable,
    };
    const wholes = try file.gpa.alloc(Whole, readers[0].metadata.columns.len);
    defer file.gpa.free(wholes);
    @memset(wholes, .{});
    defer for (wholes) |*whole| whole.batch.deinit(file.gpa);
    var chunks: usize = 0;
    var refused: usize = 0;
    for (0..readers[0].metadata.row_groups.len) |group| {
        for (wholes, 0..) |*whole, column| {
            whole.refusal = errorOf(readers[0].readColumnInto(file.gpa, group, column, .{}, &whole.batch));
            refused += @intFromBool(whole.refusal != null);
            chunks += 1;
        }
        for (readers, both) |reader, source| {
            for (wholes, 0..) |*whole, column| for (std.enums.values(ColumnPath)) |path| {
                const found = whole.compare(file.gpa, reader, group, column, path);
                if (!whole.expects(found)) return file.say(.FAIL, "column {d} of group {d} by {t} from the {t}: {?t}, and whole: {?t}", .{ column, group, path, source, errorOf(found), whole.refusal });
            };
            for ([_]usize{ 65_536, 7, 1 }) |rows| {
                var fields: support.Fields = .{ .columns = reader.metadata.columns };
                while (fields.next()) |field| {
                    const found = compareRecords(file.gpa, reader, .{ .row_groups = &.{group}, .fields = &.{field.number}, .max_rows = rows }, wholes[field.first..][0..field.leaves.len]);
                    if (!expectsAll(wholes[field.first..][0..field.leaves.len], found)) return file.say(.FAIL, "field {d} of group {d} as records of up to {d} rows from the {t}: {?t}", .{ field.number, group, rows, source, errorOf(found) });
                }
            }
            for ([_]RecordOptions{ .{}, .{ .max_output_bytes = 3000 } }) |options| {
                var all = options;
                all.row_groups = &.{group};
                const found = compareRecords(file.gpa, reader, all, wholes);
                const one_record_is_larger = options.max_output_bytes == 3000 and failsWith(found, error.OutputTooLarge);
                if (!expectsAll(wholes, found) and !one_record_is_larger) return file.say(.FAIL, "every field of group {d} as records of up to {d} bytes from the {t}: {?t}", .{ group, all.max_output_bytes, source, errorOf(found) });
            }
        }
    }
    if (refused == 0) try readRecords(file.gpa, readers[0], .{}, no_limit);
    return file.say(.pass, "chunks={d} refused={d}", .{ chunks, refused });
}

const ColumnPath = enum { spaced, dense, cursor, short_cursor };

const Whole = struct {
    batch: zparq.ColumnChunk = .{},
    refusal: ?anyerror = null,
    rows: usize = 0,
    entries: usize = 0,
    slots: usize = 0,

    fn expects(whole: Whole, found: anyerror!void) bool {
        if (failsWith(found, error.Differs)) return false;
        return (whole.refusal == null) == (errorOf(found) == null);
    }

    fn compare(whole: *Whole, gpa: Allocator, reader: *zparq.Reader, group: usize, column: usize, path: ColumnPath) !void {
        whole.restart();
        if (path == .spaced or path == .dense) {
            var batch = try reader.readColumn(gpa, group, column, .{ .layout = if (path == .dense) .dense else .spaced });
            defer batch.deinit(gpa);
            if (whole.refusal == null and !(if (path == .dense) whole.holdsDense(&batch) else sameBatch(&whole.batch, &batch))) return error.Differs;
            return;
        }
        if (reader.metadata.columns[column].max_repetition_level > 0) return if (whole.refusal) |refusal| refusal;
        var cursor: zparq.ColumnCursor = try .init(reader, group, column, if (path == .cursor) .{} else .{ .max_rows = 3 });
        defer cursor.deinit();
        while (try cursor.next()) |view| if (whole.refusal == null and !whole.goesOn(view)) return error.Differs;
        if (whole.refusal == null and !whole.isDone()) return error.Differs;
    }

    fn restart(whole: *Whole) void {
        whole.rows = 0;
        whole.entries = 0;
        whole.slots = 0;
    }

    fn skipTo(whole: *Whole, row: usize) void {
        const batch = &whole.batch;
        const repetitions = batch.repetitionLevels() orelse {
            whole.rows = row;
            whole.entries = row;
            whole.slots = row;
            return;
        };
        while (whole.entries < batch.len) : (whole.entries += 1) {
            if (repetitions[whole.entries] == 0) {
                if (whole.rows == row) return;
                whole.rows += 1;
            }
            whole.slots += @intFromBool(batch.definitionLevels().?[whole.entries] >= batch.element_definition_level);
        }
    }

    fn holdsRows(whole: *Whole, range: zparq.RowRange, view: zparq.ColumnView) bool {
        whole.skipTo(@intCast(range.start));
        var end = whole.*;
        end.skipTo(@intCast(range.end));
        return whole.goesOn(view) and whole.rows == end.rows and whole.entries == end.entries and whole.slots == end.slots;
    }

    fn isDone(whole: Whole) bool {
        return whole.rows == whole.batch.rowCount() and whole.entries == whole.batch.len and whole.slots == whole.batch.valueCount();
    }

    fn goesOn(whole: *Whole, view: zparq.ColumnView) bool {
        const batch = view.batch;
        const slot_for_each_entry = batch.max_repetition_level == 0 and batch.valueCount() == batch.len;
        const first = if (slot_for_each_entry) view.offset else 0;
        const entries = if (slot_for_each_entry) view.len else batch.len;
        const slots = if (slot_for_each_entry) view.len else batch.valueCount();
        defer {
            whole.rows += view.len;
            whole.entries += entries;
            whole.slots += slots;
        }
        return whole.entries + entries <= whole.batch.len and whole.slots + slots <= whole.batch.valueCount() and
            whole.nullsIn(entries) == (if (slot_for_each_entry) view.nullCount() else batch.nullCount()) and
            goOn(whole.batch.definitionLevels(), whole.entries, batch.definitionLevels(), first, entries) and
            goOn(whole.batch.repetitionLevels(), whole.entries, batch.repetitionLevels(), first, entries) and
            sameValues(&whole.batch, whole.slots, batch, first, slots);
    }

    fn nullsIn(whole: Whole, entries: usize) usize {
        var nulls: usize = 0;
        if (whole.batch.definitionLevels()) |levels| {
            for (levels[whole.entries..][0..entries]) |level| nulls += @intFromBool(level < whole.batch.max_definition_level);
        } else for (whole.slots..whole.slots + entries) |slot| nulls += @intFromBool(whole.batch.isNull(slot));
        return nulls;
    }

    fn holdsDense(whole: Whole, dense: *const zparq.ColumnChunk) bool {
        if (whole.batch.rowCount() != dense.rowCount() or whole.batch.nullCount() != dense.nullCount()) return false;
        var next: usize = 0;
        for (0..whole.batch.valueCount()) |slot| {
            if (whole.batch.isNull(slot)) continue;
            if (next == dense.valueCount() or !sameValues(&whole.batch, slot, dense, next, 1)) return false;
            next += 1;
        }
        return next == dense.valueCount();
    }
};

fn goOn(whole: ?[]const u16, at: usize, part: ?[]const u16, first: usize, count: usize) bool {
    const levels = whole orelse return part == null;
    return std.mem.eql(u16, levels[at..][0..count], (part orelse return false)[first..][0..count]);
}

fn failsWith(found: anyerror!void, expected: anyerror) bool {
    return if (found) |_| false else |err| err == expected;
}

fn expectsAll(wholes: []const Whole, found: anyerror!void) bool {
    if (failsWith(found, error.Differs)) return false;
    return for (wholes) |whole| {
        if (whole.refusal != null) break errorOf(found) != null;
    } else errorOf(found) == null;
}

fn compareRecords(gpa: Allocator, reader: *const zparq.Reader, options: RecordOptions, wholes: []Whole) !void {
    for (wholes) |*whole| whole.restart();
    const whole_group = for (wholes) |whole| {
        if (whole.refusal != null) break false;
    } else true;
    var stream: RecordBatchReader = try .init(gpa, reader, options);
    defer stream.deinit();
    while (try stream.next()) |batch| for (batch.columns, wholes) |view, *whole| {
        if (whole_group and !whole.goesOn(view)) return error.Differs;
    };
    if (whole_group) for (wholes) |whole| if (!whole.isDone()) return error.Differs;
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

fn filter(init: std.process.Init, args: *support.Arguments, out: *Io.Writer) !u8 {
    const arena = init.arena.allocator();
    var input: support.Input = try .open(init, try args.take([]const u8));
    defer input.close();
    const metadata = input.reader.metadata;
    const filters = try arena.alloc([]const predicate.Term, args.rest.len);
    for (filters, args.rest) |*terms, text| terms.* = try parseFilter(arena, text);
    const wholes = try arena.alloc(Whole, metadata.columns.len);
    @memset(wholes, .{});
    defer for (wholes) |*whole| whole.batch.deinit(init.gpa);
    for (0..metadata.row_groups.len) |group| {
        for (wholes, 0..) |*whole, column| try input.reader.readColumnInto(init.gpa, group, column, .{}, &whole.batch);
        for (filters, 0..) |terms, number| {
            for (wholes) |*whole| whole.restart();
            var stream: RecordBatchReader = try .init(init.gpa, &input.reader, .{ .row_groups = &.{group}, .filter = terms });
            defer stream.deinit();
            while (try stream.next()) |batch| {
                const range = stream.batchRange();
                try out.print("{d}\t{d}\t{d}\t{d}\n", .{ number, range.group, range.start, range.end });
                for (batch.columns, wholes, 0..) |view, *whole, column| if (range.group != group or !whole.holdsRows(range, view)) {
                    try out.print("FAIL\tcolumn {d} has other rows\n", .{column});
                    return 1;
                };
            }
        }
    }
    return 0;
}

fn parseFilter(arena: Allocator, text: []const u8) ![]const predicate.Term {
    var terms: std.ArrayList(predicate.Term) = .empty;
    var parts = std.mem.splitScalar(u8, text, ',');
    while (parts.next()) |part| {
        var words: std.ArrayList([]const u8) = .empty;
        var split = std.mem.tokenizeScalar(u8, part, ' ');
        while (split.next()) |word| try words.append(arena, word);
        var args: support.Arguments = .{ .arena = arena, .rest = words.items };
        const field = try args.take(usize);
        const op: predicate.Op = switch (try args.take(std.meta.Tag(predicate.Op))) {
            .is_null => .is_null,
            .is_not_null => .is_not_null,
            .between => .{ .between = .{ .lo = try takeLiteral(&args), .hi = try takeLiteral(&args) } },
            inline else => |tag| @unionInit(predicate.Op, @tagName(tag), try takeLiteral(&args)),
        };
        if (args.rest.len > 0) return error.Usage;
        try terms.append(arena, .{ .field = field, .op = op });
    }
    return terms.items;
}

fn takeLiteral(args: *support.Arguments) !predicate.Literal {
    const word = try args.take([]const u8);
    const value = word[1..];
    return switch (word[0]) {
        'i' => .{ .signed = try std.fmt.parseInt(i64, value, 10) },
        'u' => .{ .unsigned = try std.fmt.parseInt(u64, value, 10) },
        'f' => .{ .float = try std.fmt.parseFloat(f64, value) },
        'x' => .{ .bytes = try std.fmt.hexToBytes(try args.arena.alloc(u8, value.len / 2), value) },
        else => error.Usage,
    };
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

test "[unit] - [sweeps]: the points of a sweep rise, and the seeds reach all of them" {
    for (1..50) |size| for (1..size + 1) |points| {
        var reached: std.StaticBitSet(50) = .initEmpty();
        for (0..size) |seed| {
            var previous: ?usize = null;
            for (0..points) |point| {
                const at = spread(point, points, size, seed);
                if (previous) |before| try std.testing.expect(at > before);
                previous = at;
                reached.set(at);
            }
        }
        try std.testing.expectEqual(size, reached.count());
    };
}

test "[unit] - [paths]: parts have to go on where the last one ended, with the same values" {
    const gpa = std.testing.allocator;
    var whole: Whole = .{ .batch = .{ .physical_type = .int32, .len = 3, .value_count = 3, .row_count = 3 } };
    defer whole.batch.deinit(gpa);
    try whole.batch.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(&[_]i32{ 1, 2, 3 }));
    const part: zparq.ColumnView = .{ .batch = &whole.batch, .offset = 0, .len = 2 };
    const rest: zparq.ColumnView = .{ .batch = &whole.batch, .offset = 2, .len = 1 };
    try std.testing.expect(whole.goesOn(part) and !whole.isDone());
    try std.testing.expect(whole.goesOn(rest) and whole.isDone());
    try std.testing.expect(!whole.goesOn(rest));
    whole.restart();
    try std.testing.expect(!whole.goesOn(rest));
}

test "[unit] - [filter]: a view holds the rows of a list that its range names, and no others" {
    const gpa = std.testing.allocator;
    var whole: Whole = .{ .batch = .{ .physical_type = .int32, .max_definition_level = 1, .max_repetition_level = 1, .element_definition_level = 1, .len = 5, .value_count = 4, .row_count = 3 } };
    defer whole.batch.deinit(gpa);
    try whole.batch.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(&[_]i32{ 1, 2, 3, 4 }));
    try whole.batch.def_levels.appendSlice(gpa, &.{ 1, 1, 0, 1, 1 });
    try whole.batch.rep_levels.appendSlice(gpa, &.{ 0, 1, 0, 0, 1 });
    var last_row: zparq.ColumnChunk = .{ .physical_type = .int32, .max_definition_level = 1, .max_repetition_level = 1, .element_definition_level = 1, .len = 2, .value_count = 2, .row_count = 1 };
    defer last_row.deinit(gpa);
    try last_row.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(&[_]i32{ 3, 4 }));
    try last_row.def_levels.appendSlice(gpa, &.{ 1, 1 });
    try last_row.rep_levels.appendSlice(gpa, &.{ 0, 1 });
    const view: zparq.ColumnView = .{ .batch = &last_row, .offset = 0, .len = 1 };
    for ([_]zparq.RowRange{ .{ .group = 0, .start = 2, .end = 3 }, .{ .group = 0, .start = 0, .end = 1 }, .{ .group = 0, .start = 1, .end = 3 } }, [_]bool{ true, false, false }) |range, holds| {
        whole.restart();
        try std.testing.expectEqual(holds, whole.holdsRows(range, view));
    }
}

test "[unit] - [filter]: the terms of a filter are read as the library has them" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectEqualDeep(@as([]const predicate.Term, &.{
        .{ .field = 0, .op = .{ .between = .{ .lo = .{ .signed = -5 }, .hi = .{ .unsigned = 7 } } } },
        .{ .field = 3, .op = .is_null },
        .{ .field = 1, .op = .{ .lt = .{ .float = 0.5 } } },
        .{ .field = 2, .op = .{ .eq = .{ .bytes = "ab" } } },
    }), try parseFilter(arena.allocator(), "0 between i-5 u7,3 is_null,1 lt f0.5,2 eq x6162"));
    for ([_][]const u8{ "", "0", "0 eq", "0 eq 5", "0 is_null i5", "0 like x61" }) |text| try std.testing.expectError(error.Usage, parseFilter(arena.allocator(), text));
}
