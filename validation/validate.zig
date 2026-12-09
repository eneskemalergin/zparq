//! In-process validation of the zparq module on whole files.
//!
//!   validate leaks [--max-failures N] [--part K/N] [--forced-leak] FILE...
//!     Reads every column of every row group through each public read path
//!     (whole columns in both layouts, the column cursor, record export, and
//!     the default `RecordBatchReader` at its default batch size
//!     and at one record per batch; filtered and seeked streams, row groups
//!     with chosen fields, the Arrow C Data stream, cursor selection and view
//!     copies, IPC streams and files written and read back with the zstd and
//!     LZ4 body codecs, the record stream written through `RecordWriter` and
//!     read back, and flat columns exported to and imported from Arrow arrays)
//!     from a buffer and from a file, and requires no leaked bytes. The same reads then run
//!     under a small decode budget, which refuses some pages. With --forced-leak,
//!     each read keeps one allocation, a negative control that the check must fail.
//!     Then fails each allocation in turn, up to N failure points per file
//!     (spread evenly when there are more), and requires every run to end in
//!     an error or a result, with no leak and no crash.
//!
//!   validate corrupt [--max-offsets N] [--part K/N] FILE...
//!     Flips each byte of the file in turn (the leading magic, the pages, the
//!     footer, its length, and the trailing magic; up to N offsets per file,
//!     spread evenly), with checksums verified and with them ignored under
//!     small page and decode limits, and reads every column through each
//!     public read path that leaks reads: each read must end in a value or an
//!     error, with no leak and no crash. A file with no page region, or whose
//!     footer length does not fit the file, is skipped: nothing was checked.
//!
//!   validate sources FILE...
//!     Requires buffer input and positional file input to give identical
//!     batches for every column and layout, and identical record batches from
//!     `RecordBatchReader` at both batch sizes. A file the buffer input refuses
//!     must be refused by the file input with the same error.
//!
//!   validate allocators FILE...
//!     The allocators of the standard library that a program may use in place of libc's:
//!     pages from the kernel, the multi-threaded allocator, and an arena. With each of them
//!     a file must read as many columns as with libc's, through every public read path that
//!     leaks reads, and its records must be written again as the same bytes. The records of a
//!     table whose pages grow to several MiB are read and written with each of them first.
//!
//!   validate single-stream FILE...
//!     One `RecordBatchReader` over every top-level field, at the default
//!     limits, must read every row group of a file that every column reads on
//!     its own. A file the stream refuses while every column reads is a FAIL.
//!
//!   validate stats FILE...
//!     Each FLOAT, DOUBLE, or FLOAT16 column chunk that carries an nan_count
//!     statistic must decode to that many NaN values, nulls excluded. A file
//!     with no such statistic is skipped: nothing was checked.
//!
//!   validate fuzz --seed N --seconds S [--part K/N] [--keep DIR] [--case I] FILE...
//!     Reads damaged copies of the files; see fuzz.zig.
//!
//!   validate random --seed N [--cases C] [--part K/N] [--keep DIR] [--case I]
//!     Writes random tables and reads them back; see random.zig. It takes no file.
//!
//! With `--part K/N`, leaks and corrupt run only the failure points or offsets
//! whose position modulo N is K, so N processes with parts 0/N to N-1/N split one
//! sweep between them and together run each case once.
//!
//! One line per file goes to stdout: "pass", "skip", or "FAIL", then the file and
//! the counts. The exit status is 1 when any file fails, 3 when a file was
//! skipped and none failed or when no file was given, and 2 on a usage error.
//! Errors a column returns (an unsupported encoding, a corrupt page) are part of
//! the read, not failures: the check is about memory, not coverage.

const std = @import("std");
const zparq = @import("zparq");

const Ledger = @import("ledger.zig").Ledger;
const fuzz = @import("fuzz.zig");
const random_tables = @import("random.zig");

const Io = std.Io;
const Allocator = std.mem.Allocator;

/// `args[0]` is the command name; the flags, then the files, follow it.
pub fn run(init: std.process.Init, args: []const []const u8) !u8 {
    if (args.len == 0) return usage();
    const io = init.io;
    var max_failures: usize = 2000;
    var forced_leak = false;
    var part: Part = .{};
    var fuzzing: fuzz.Options = .{};
    var cases: u64 = 1000;
    var first: usize = 1;
    while (first < args.len and std.mem.startsWith(u8, args[first], "--")) : (first += 1) {
        if (std.mem.eql(u8, args[first], "--forced-leak")) {
            forced_leak = true;
        } else if (std.mem.eql(u8, args[first], "--part")) {
            first += 1;
            if (first >= args.len) return usage();
            part = Part.parse(args[first]) orelse return usage();
        } else if (std.mem.eql(u8, args[first], "--keep")) {
            first += 1;
            if (first >= args.len) return usage();
            fuzzing.keep = args[first];
        } else if (std.mem.eql(u8, args[first], "--seed") or std.mem.eql(u8, args[first], "--seconds") or std.mem.eql(u8, args[first], "--case") or std.mem.eql(u8, args[first], "--cases")) {
            first += 1;
            if (first >= args.len) return usage();
            const number = std.fmt.parseInt(u64, args[first], 10) catch return usage();
            const name = args[first - 1];
            if (std.mem.eql(u8, name, "--seed")) fuzzing.seed = number else if (std.mem.eql(u8, name, "--seconds")) fuzzing.seconds = number else if (std.mem.eql(u8, name, "--cases")) cases = number else fuzzing.case = number;
        } else if (std.mem.eql(u8, args[first], "--max-failures") or std.mem.eql(u8, args[first], "--max-offsets")) {
            first += 1;
            if (first >= args.len) return usage();
            max_failures = std.fmt.parseInt(usize, args[first], 10) catch return usage();
        } else {
            return usage();
        }
    }
    var out_buffer: [4096]u8 = undefined;
    var out = Io.File.stdout().writerStreaming(io, &out_buffer);
    const w = &out.interface;
    if (std.mem.eql(u8, args[0], "random")) {
        if (first < args.len) return usage();
        const status = try random_tables.run(io, w, .{ .seed = fuzzing.seed, .cases = cases, .part = part.index, .parts = part.count, .keep = fuzzing.keep, .case = fuzzing.case });
        try w.flush();
        return status;
    }
    // No file means nothing is checked: that is incomplete, never a pass.
    if (first >= args.len) {
        std.debug.print("validate {s}: no input file\n", .{args[0]});
        return 3;
    }
    if (std.mem.eql(u8, args[0], "fuzz")) {
        fuzzing.part = part.index;
        fuzzing.parts = part.count;
        const status = try fuzz.run(init.gpa, io, w, fuzzing, args[first..]);
        try w.flush();
        return status;
    }
    var failed = false;
    var skipped = false;
    if (std.mem.eql(u8, args[0], "allocators")) {
        const bytes = try growingPages(init.gpa);
        defer init.gpa.free(bytes);
        failed = !try allocators(w, init.gpa, io, null, bytes);
    }
    for (args[first..]) |path| {
        const bytes = Io.Dir.cwd().readFileAlloc(io, path, init.gpa, .unlimited) catch |err| {
            try w.print("FAIL\t{s}\tcannot read: {t}\n", .{ path, err });
            failed = true;
            continue;
        };
        defer init.gpa.free(bytes);
        const outcome: Outcome = if (std.mem.eql(u8, args[0], "leaks"))
            verdict(try leaks(w, io, path, bytes, max_failures, forced_leak, part))
        else if (std.mem.eql(u8, args[0], "corrupt"))
            try corrupt(w, init.gpa, io, path, bytes, max_failures, part)
        else if (std.mem.eql(u8, args[0], "sources"))
            verdict(try sources(w, init.gpa, io, path, bytes))
        else if (std.mem.eql(u8, args[0], "allocators"))
            verdict(try allocators(w, init.gpa, io, path, bytes))
        else if (std.mem.eql(u8, args[0], "single-stream"))
            verdict(try singleStream(w, init.gpa, path, bytes))
        else if (std.mem.eql(u8, args[0], "stats"))
            try nanStatistics(w, init.gpa, path, bytes)
        else
            return usage();
        switch (outcome) {
            .pass => {},
            .fail => failed = true,
            .skip => skipped = true,
        }
        try w.flush();
    }
    try w.flush();
    return if (failed) 1 else if (skipped) 3 else 0;
}

/// What a check made of one file. A skip checked nothing on the file, so it is
/// reported as incomplete, never as a pass.
const Outcome = enum { pass, fail, skip };

fn verdict(ok: bool) Outcome {
    return if (ok) .pass else .fail;
}

pub fn usage() u8 {
    std.debug.print("usage: validate leaks [--max-failures N] [--part K/N] [--forced-leak] FILE... | validate corrupt [--max-offsets N] [--part K/N] FILE... | validate sources FILE... | validate allocators FILE... | validate single-stream FILE... | validate stats FILE... | validate fuzz --seed N --seconds S [--part K/N] [--keep DIR] [--case I] FILE... | validate random --seed N [--cases C] [--part K/N] [--keep DIR] [--case I]\n", .{});
    return 2;
}

const Input = struct {
    bytes: []const u8,
    io: Io,
    path: []const u8,
    /// A negative control: keep one allocation that no read frees, so `leaks`
    /// must fail (`validate leaks --forced-leak`).
    forced_leak: bool = false,
};

/// Every public read path over one input, with the reader's options. Column
/// errors are expected and skipped; only allocation failures propagate, so a
/// run under a failing allocator stops at the induced failure. Returns the
/// number of whole-column reads that decoded.
fn readEverything(allocator: Allocator, input: Input, from_file: bool, options: zparq.ReaderOptions) !usize {
    if (input.forced_leak) _ = try allocator.alloc(u8, 16);
    var decoded: usize = 0;
    var file: ?Io.File = null;
    defer if (file) |f| f.close(input.io);
    var reader = if (from_file) blk: {
        file = try Io.Dir.cwd().openFile(input.io, input.path, .{});
        break :blk zparq.openFile(allocator, input.io, file.?, options) catch |err| {
            try passOom(err);
            return decoded;
        };
    } else zparq.openBuffer(allocator, input.bytes, options) catch |err| {
        try passOom(err);
        return decoded;
    };
    defer reader.deinit();

    var batch: zparq.ColumnChunk = .{};
    defer batch.deinit(allocator);
    for (reader.metadata.row_groups, 0..) |_, group| {
        for (reader.metadata.columns, 0..) |_, column| {
            inline for (.{ zparq.Layout.dense, zparq.Layout.spaced }) |layout| {
                if (reader.readColumnInto(allocator, group, column, .{ .layout = layout }, &batch)) |_| {
                    if (layout == .spaced) decoded += 1;
                } else |err| try passOom(err);
            }
            if (zparq.ColumnCursor.init(&reader, group, column, .{})) |cursor_value| {
                var cursor = cursor_value;
                defer cursor.deinit();
                while (cursor.next() catch |err| blk: {
                    try passOom(err);
                    break :blk null;
                }) |_| {}
            } else |err| try passOom(err);
        }
        if (zparq.readRowGroup(allocator, &reader, group)) |record_value| {
            var record = record_value;
            record.deinit();
        } else |err| try passOom(err);
    }
    for ([_]usize{ default_batch_rows, 1 }) |max_rows| {
        var stream = zparq.RecordBatchReader.init(allocator, &reader, streamOptions(options, max_rows)) catch |err| {
            try passOom(err);
            continue;
        };
        defer stream.deinit();
        var batches: usize = 0;
        while (stream.next() catch |err| blk: {
            try passOom(err);
            break :blk null;
        }) |_| {
            batches += 1;
            if (max_rows == 1 and batches == single_rows) break;
        }
    }
    // Each top-level field that can be a dictionary is exported as one, through the
    // stream's Arrow arrays. A field that cannot be one is refused by the reader.
    const top_level = if (reader.metadata.schema.len > 0) reader.metadata.schema[0].num_children else 0;
    for (0..top_level) |field| {
        var stream = zparq.RecordBatchReader.init(allocator, &reader, .{ .dictionary_fields = &.{field} }) catch |err| {
            try passOom(err);
            continue;
        };
        defer stream.deinit();
        while (stream.nextArray() catch |err| blk: {
            try passOom(err);
            break :blk null;
        }) |array| {
            var owned = array;
            if (owned.release) |release| release(&owned);
        }
    }
    // Each top-level field is also exported as a view array, which a field that
    // cannot be one is refused for.
    for (0..top_level) |field| {
        var stream = zparq.RecordBatchReader.init(allocator, &reader, .{ .view_fields = &.{field} }) catch |err| {
            try passOom(err);
            continue;
        };
        defer stream.deinit();
        while (stream.nextArray() catch |err| blk: {
            try passOom(err);
            break :blk null;
        }) |array| {
            var owned = array;
            if (owned.release) |release| release(&owned);
        }
    }
    try readFilteredAndSelected(allocator, &reader, top_level);
    try exportedRecordStream(allocator, &reader);
    try selectEveryColumn(allocator, &reader);
    try ipcRoundTrip(allocator, &reader, .stream, null);
    try ipcRoundTrip(allocator, &reader, .file, .zstd);
    try ipcRoundTrip(allocator, &reader, .stream, .lz4_frame);
    try recordWriteRoundTrip(allocator, &reader);
    try flatArrowRoundTrip(allocator, &reader);
    return decoded;
}

/// Writes the record stream through `RecordWriter` into memory, then reads the
/// written bytes back as a record stream.
fn recordWriteRoundTrip(allocator: Allocator, reader: *const zparq.Reader) !void {
    var records = zparq.RecordBatchReader.init(allocator, reader, .{}) catch |err| return passOom(err);
    var source = zparq.arrow.exportRecordStream(records) catch |err| {
        records.deinit();
        return passOom(err);
    };
    defer if (source.release) |release| release(&source);
    var schema: zparq.arrow.Schema = .{};
    if (source.get_schema.?(&source, &schema) != 0) return;
    defer if (schema.release) |release| release(&schema);

    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    var writer = zparq.writer.RecordWriter.init(allocator, &output.writer, &schema, .{}) catch |err| return passOom(err);
    defer writer.deinit();
    writer.writeStream(&source) catch |err| return passOom(err);
    writer.finish() catch |err| return passOom(err);

    var written = zparq.openBuffer(allocator, output.written(), .{}) catch |err| return passOom(err);
    defer written.deinit();
    var stream = zparq.RecordBatchReader.init(allocator, &written, .{}) catch |err| return passOom(err);
    defer stream.deinit();
    while (stream.next() catch |err| blk: {
        try passOom(err);
        break :blk null;
    }) |_| {}
}

/// Exports each flat column of the first row group as an Arrow array and imports
/// the array back. A column the export refuses is skipped.
fn flatArrowRoundTrip(allocator: Allocator, reader: *zparq.Reader) !void {
    if (reader.metadata.row_groups.len == 0) return;
    for (0..reader.metadata.columns.len) |column| {
        var batch: zparq.ColumnChunk = .{};
        defer batch.deinit(allocator);
        reader.readColumnInto(allocator, 0, column, .{ .layout = .spaced }, &batch) catch |err| {
            try passOom(err);
            continue;
        };
        var exported = zparq.arrow.exportBatch(allocator, &batch, "value") catch |err| {
            try passOom(err);
            continue;
        };
        defer exported.deinit();
        var copied = zparq.arrow.importArray(allocator, &exported.array, &exported.schema) catch |err| {
            try passOom(err);
            continue;
        };
        copied.deinit(allocator);
    }
}

/// Filtered and seeked streams, and whole row groups with a chosen set of fields.
/// A filter literal of each kind is tried on each top-level field: a literal of
/// another kind than the column's is refused, and the matching one reads, so the
/// page index can seek past the pages a greater-than literal rules out.
fn readFilteredAndSelected(allocator: Allocator, reader: *zparq.Reader, top_level: usize) !void {
    const literals = [_]zparq.predicate.Literal{ .{ .signed = 1 }, .{ .unsigned = 1 }, .{ .float = 0.5 }, .{ .bytes = "m" } };
    for (0..top_level) |field| {
        for (literals) |literal| {
            const filter = [_]zparq.predicate.Term{.{ .field = field, .op = .{ .gt = literal } }};
            var stream = zparq.RecordBatchReader.init(allocator, reader, .{ .filter = &filter }) catch |err| {
                try passOom(err);
                continue;
            };
            defer stream.deinit();
            while (stream.next() catch |err| blk: {
                try passOom(err);
                break :blk null;
            }) |_| {}
        }
    }
    if (reader.metadata.row_groups.len > 0) {
        const last = [_]usize{reader.metadata.row_groups.len - 1};
        var stream = zparq.RecordBatchReader.init(allocator, reader, .{ .row_groups = &last }) catch |err| return passOom(err);
        defer stream.deinit();
        while (stream.next() catch |err| blk: {
            try passOom(err);
            break :blk null;
        }) |_| {}
    }
    for (reader.metadata.row_groups, 0..) |_, group| {
        for (0..top_level) |field| {
            const columns = [_]usize{field};
            if (zparq.readRowGroupFields(allocator, reader, group, &columns)) |value| {
                var owned = value;
                owned.deinit();
            } else |err| try passOom(err);
        }
    }
}

/// The record stream as an Arrow C Data stream, pulled through its `get_next`
/// callback until the end, an error status, or `single_rows` batches.
fn exportedRecordStream(allocator: Allocator, reader: *const zparq.Reader) !void {
    var records = zparq.RecordBatchReader.init(allocator, reader, .{ .max_rows = 1 }) catch |err| return passOom(err);
    var stream = zparq.arrow.exportRecordStream(records) catch |err| {
        records.deinit();
        return passOom(err);
    };
    defer if (stream.release) |release| release(&stream);
    for (0..single_rows) |_| {
        var array: zparq.arrow.Array = .{};
        if (stream.get_next.?(&stream, &array) != 0) break;
        const release = array.release orelse break;
        release(&array);
    }
}

/// Moves one cursor over every flat leaf with `select`, and copies each view it
/// returns, so the selection, the page buffers, and the copies all allocate.
fn selectEveryColumn(allocator: Allocator, reader: *const zparq.Reader) !void {
    var cursor: ?zparq.ColumnCursor = null;
    defer if (cursor) |*live| live.deinit();
    for (0..reader.metadata.columns.len) |column| {
        if (zparq.ColumnCursor.init(reader, 0, column, .{})) |value| {
            cursor = value;
            break;
        } else |err| try passOom(err);
    }
    if (cursor == null) return;
    const open = &cursor.?;
    for (0..reader.metadata.row_groups.len) |group| {
        for (0..reader.metadata.columns.len) |column| {
            open.select(group, column) catch |err| {
                try passOom(err);
                continue;
            };
            while (open.next() catch |err| blk: {
                try passOom(err);
                break :blk null;
            }) |view| {
                var copied = view.copy(allocator) catch |err| {
                    try passOom(err);
                    continue;
                };
                copied.deinit(allocator);
            }
        }
    }
}

/// Writes the record stream as an IPC stream or file, with `codec`, and reads the
/// bytes back through the IPC reader's Arrow stream.
fn ipcRoundTrip(allocator: Allocator, reader: *const zparq.Reader, kind: enum { stream, file }, codec: ?zparq.ipc.BodyCodec) !void {
    var records = zparq.RecordBatchReader.init(allocator, reader, .{}) catch |err| return passOom(err);
    var source = zparq.arrow.exportRecordStream(records) catch |err| {
        records.deinit();
        return passOom(err);
    };
    defer if (source.release) |release| release(&source);
    var schema: zparq.arrow.Schema = .{};
    if (source.get_schema.?(&source, &schema) != 0) return;
    defer if (schema.release) |release| release(&schema);

    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    switch (kind) {
        .stream => {
            var writer = zparq.ipc.StreamWriter.init(allocator, &output.writer, &schema, .{ .compression = codec }) catch |err| return passOom(err);
            defer writer.deinit();
            writer.writeStream(&source) catch |err| return passOom(err);
            writer.finish() catch |err| return passOom(err);
        },
        .file => {
            var writer = zparq.ipc.FileWriter.init(allocator, &output.writer, &schema, .{ .compression = codec }) catch |err| return passOom(err);
            defer writer.deinit();
            writer.writeStream(&source) catch |err| return passOom(err);
            writer.finish() catch |err| return passOom(err);
        },
    }

    const bytes = output.written();
    switch (kind) {
        .stream => {
            var input = std.Io.Reader.fixed(bytes);
            const ipc_reader = zparq.ipc.StreamReader.init(allocator, &input, .{}) catch |err| return passOom(err);
            var read = zparq.ipc.exportStream(ipc_reader) catch |err| {
                var owned = ipc_reader;
                owned.deinit();
                return passOom(err);
            };
            defer if (read.release) |release| release(&read);
            drainArrowStream(&read);
        },
        .file => {
            const ipc_reader = zparq.ipc.FileReader.openBuffer(allocator, bytes, .{}) catch |err| return passOom(err);
            var read = zparq.ipc.exportFileStream(ipc_reader) catch |err| {
                var owned = ipc_reader;
                owned.deinit();
                return passOom(err);
            };
            defer if (read.release) |release| release(&read);
            drainArrowStream(&read);
        },
    }
}

fn drainArrowStream(stream: *zparq.arrow.Stream) void {
    while (true) {
        var array: zparq.arrow.Array = .{};
        if (stream.get_next.?(stream, &array) != 0) return;
        const release = array.release orelse return;
        release(&array);
    }
}

/// Batches of one record that a read takes from a stream. They cross pages and row groups
/// of the small files, and past them a long file repeats itself. The checks that compare
/// values read every one.
const single_rows = 200;

const default_batch_rows = (zparq.RecordBatchReaderOptions{}).max_rows;

/// The decode budget of the small-budget leak reads: small enough that some pages
/// of the fixtures are refused with DecodeTooLarge.
const small_decode_bytes: usize = 1024;

/// The stream's options for one read: its defaults, with the page limit of
/// `options` where that is smaller. The reader's decode limit caps every stream
/// as well, so the stream keeps its scaled default decode budget.
fn streamOptions(options: zparq.ReaderOptions, max_rows: usize) zparq.RecordBatchReaderOptions {
    const defaults: zparq.RecordBatchReaderOptions = .{};
    return .{
        .max_rows = max_rows,
        .max_stored_page_bytes = @min(defaults.max_stored_page_bytes, options.max_uncompressed_page_bytes),
    };
}

fn passOom(err: anyerror) error{OutOfMemory}!void {
    if (err == error.OutOfMemory) return error.OutOfMemory;
}

/// The allocation index that failure point `i` of `points` fails. The points
/// split `allocations` into `points` runs of allocations, and each point fails
/// the last allocation of its run, so point `points - 1` is the final
/// allocation. Requires `points <= allocations`.
fn failurePoint(i: usize, points: usize, allocations: usize) usize {
    return (i + 1) * allocations / points - 1;
}

fn leaks(w: *Io.Writer, io: Io, path: []const u8, bytes: []const u8, max_failures: usize, forced_leak: bool, part: Part) !bool {
    const input: Input = .{ .bytes = bytes, .io = io, .path = path, .forced_leak = forced_leak };
    var allocations: usize = 0;
    var ledger: Ledger = .{};
    defer ledger.deinit();
    for ([_]bool{ false, true }) |from_file| {
        var counting = std.testing.FailingAllocator.init(ledger.allocator(), .{});
        _ = readEverything(counting.allocator(), input, from_file, .{}) catch |err| {
            try w.print("FAIL\t{s}\tunexpected {t} without an induced failure\n", .{ path, err });
            return false;
        };
        if (!ledger.settle()) {
            try w.print("FAIL\t{s}\tleak or wrong free reading from {s}\n", .{ path, if (from_file) "file" else "buffer" });
            return false;
        }
        allocations = @max(allocations, counting.allocations);
    }
    // One part of a sweep reads the file under the debug allocator too, which also unmaps
    // what is freed, so a use after a free stops the program.
    if (part.index == 0 and !try leaksStrictly(w, input)) return false;
    const points = @min(allocations, max_failures);
    var tried: usize = 0;
    var run_points: usize = 0;
    while (tried < points) : (tried += 1) {
        if (!part.owns(tried)) continue;
        run_points += 1;
        const index = failurePoint(tried, points, allocations);
        for ([_]bool{ false, true }) |from_file| {
            var failing = std.testing.FailingAllocator.init(ledger.allocator(), .{ .fail_index = index });
            _ = readEverything(failing.allocator(), input, from_file, .{}) catch {};
            if (!ledger.settle()) {
                try w.print("FAIL\t{s}\tleak or wrong free after failing allocation {d} reading from {s}\n", .{ path, index, if (from_file) "file" else "buffer" });
                return false;
            }
        }
    }
    try w.print("pass\t{s}\tallocations={d} failure_points={d}\n", .{ path, allocations, run_points });
    return true;
}

/// Reads the file under the debug allocator, at the default limits and under a small decode
/// budget: the pages and windows that do not fit that are refused with DecodeTooLarge, and
/// the refusals must not leak either.
fn leaksStrictly(w: *Io.Writer, input: Input) !bool {
    for ([_]?usize{ null, small_decode_bytes }) |budget| for ([_]bool{ false, true }) |from_file| {
        var debug: std.heap.DebugAllocator(.{}) = .init;
        const options: zparq.ReaderOptions = if (budget) |bytes| .{ .max_decode_bytes = bytes } else .{};
        const under = if (budget == null) "the default limits" else "a small decode budget";
        _ = readEverything(debug.allocator(), input, from_file, options) catch |err| {
            _ = debug.deinit();
            try w.print("FAIL\t{s}\tunexpected {t} under {s}\n", .{ input.path, err, under });
            return false;
        };
        if (debug.deinit() == .leak) {
            try w.print("FAIL\t{s}\tleak reading from {s} under {s}\n", .{ input.path, if (from_file) "file" else "buffer", under });
            return false;
        }
    };
    return true;
}

fn corrupt(w: *Io.Writer, gpa: Allocator, io: Io, path: []const u8, bytes: []const u8, max_offsets: usize, part: Part) !Outcome {
    if (bytes.len < 12) return skipFile(w, path, "too short to have pages");
    // The footer length is read as a usize: a length that does not fit in front
    // of the trailer is a skip, not an overflow.
    const footer_length: usize = std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little);
    if (footer_length > bytes.len - 12) return skipFile(w, path, "footer length does not fit the file");
    const span = bytes.len - 8 - footer_length - 4;
    if (span == 0) return skipFile(w, path, "no page region");
    // Every byte of the file is a target: the leading magic, the pages, the
    // footer, its length, and the trailing magic.
    const offsets = @min(bytes.len, max_offsets);
    const copy = try gpa.dupe(u8, bytes);
    defer gpa.free(copy);
    const option_sets = [_]zparq.ReaderOptions{
        .{},
        .{ .verify_checksums = false, .max_decode_bytes = 1024 * 1024, .max_uncompressed_page_bytes = 1024 * 1024 },
    };
    var decoded: usize = 0;
    var flipped: usize = 0;
    var ledger: Ledger = .{};
    defer ledger.deinit();
    for (0..offsets) |i| {
        if (!part.owns(i)) continue;
        flipped += 1;
        const offset = if (offsets == bytes.len) i else i * bytes.len / offsets;
        copy[offset] ^= 0xff;
        defer copy[offset] ^= 0xff;
        for (option_sets) |options| {
            const count = readEverything(ledger.allocator(), .{ .bytes = copy, .io = io, .path = path }, false, options);
            if (!ledger.settle()) {
                try w.print("FAIL\t{s}\tleak or wrong free after flipping byte {d}\n", .{ path, offset });
                return .fail;
            }
            decoded += try count;
        }
    }
    try w.print("pass\t{s}\toffsets={d} decoded_columns={d}\n", .{ path, flipped, decoded });
    return .pass;
}

/// One part of a sweep, `--part K/N`: the cases whose position modulo `count` is
/// `index`. The N parts of a sweep together run each case once.
const Part = struct {
    index: usize = 0,
    count: usize = 1,

    fn parse(text: []const u8) ?Part {
        const slash = std.mem.indexOfScalar(u8, text, '/') orelse return null;
        const index = std.fmt.parseInt(usize, text[0..slash], 10) catch return null;
        const count = std.fmt.parseInt(usize, text[slash + 1 ..], 10) catch return null;
        if (count == 0 or index >= count) return null;
        return .{ .index = index, .count = count };
    }

    fn owns(part: Part, case: usize) bool {
        return case % part.count == part.index;
    }
};

fn skipFile(w: *Io.Writer, path: []const u8, reason: []const u8) !Outcome {
    try w.print("skip\t{s}\t{s}\n", .{ path, reason });
    return .skip;
}

/// Reads `bytes`, the file at `path`, with each allocator and requires what libc's gives. A
/// table that is not a file has no path, and only its records are read.
fn allocators(w: *Io.Writer, gpa: Allocator, io: Io, path: ?[]const u8, bytes: []const u8) !bool {
    const name = path orelse "(pages that grow)";
    const libc = std.heap.c_allocator;
    const expected = try rewritten(libc, gpa, bytes);
    defer if (expected) |written| gpa.free(written);
    var columns: [2]usize = @splat(0);
    if (path) |file| for (&columns, [_]bool{ false, true }) |*count, from_file| {
        count.* = try readEverything(libc, .{ .bytes = bytes, .io = io, .path = file }, from_file, .{});
    };
    for ([_][]const u8{ "page", "multi-threaded", "arena" }, 0..) |kind, number| {
        var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
        defer arena.deinit();
        const allocator = switch (number) {
            0 => std.heap.page_allocator,
            1 => std.heap.smp_allocator,
            else => arena.allocator(),
        };
        const written = try rewritten(allocator, gpa, bytes);
        defer if (written) |copy| gpa.free(copy);
        if ((written == null) != (expected == null) or (written != null and !std.mem.eql(u8, written.?, expected.?))) {
            try w.print("FAIL\t{s}\tthe records are not written as with libc: {s} allocator\n", .{ name, kind });
            return false;
        }
        if (path) |file| for (columns, [_]bool{ false, true }) |count, from_file| {
            const read = try readEverything(allocator, .{ .bytes = bytes, .io = io, .path = file }, from_file, .{});
            if (read == count) continue;
            try w.print("FAIL\t{s}\t{d} columns read from {s}, and {d} with libc: {s} allocator\n", .{ name, read, if (from_file) "file" else "buffer", count, kind });
            return false;
        };
    }
    try w.print("pass\t{s}\tcolumns={d} written={d}\n", .{ name, columns[0], if (expected) |written| written.len else 0 });
    return true;
}

/// The records of a file read and written again with `allocator`, or null when the file or a
/// column is refused. The caller frees the bytes with `gpa`.
fn rewritten(allocator: Allocator, gpa: Allocator, bytes: []const u8) !?[]u8 {
    var reader = zparq.openBuffer(allocator, bytes, .{}) catch |err| return refused(err);
    defer reader.deinit();
    var records = zparq.RecordBatchReader.init(allocator, &reader, .{}) catch |err| return refused(err);
    defer records.deinit();
    var schema = records.arrowSchema() catch |err| return refused(err);
    defer schema.release.?(&schema);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    var writer = zparq.writer.RecordWriter.init(allocator, &output.writer, &schema, .{ .writer = .{ .compression = .snappy, .dictionary = .all } }) catch |err| return refused(err);
    defer writer.deinit();
    while (records.nextArray() catch |err| return refused(err)) |array| {
        var owned = array;
        defer owned.release.?(&owned);
        writer.writeArray(&owned) catch |err| return refused(err);
    }
    try writer.finish();
    return try gpa.dupe(u8, output.written());
}

fn refused(err: anyerror) error{OutOfMemory}!?[]u8 {
    try passOom(err);
    return null;
}

/// A file of numbers and texts with one page in each column chunk, of 0.8 to 12 MB, so that the
/// buffers a reader keeps for a page grow while it reads. The caller frees the bytes.
fn growingPages(gpa: Allocator) ![]u8 {
    var output: std.Io.Writer.Allocating = .init(gpa);
    errdefer output.deinit();
    const fields = [_]zparq.writer.Field{
        .{ .name = "number", .physical_type = .int64, .nullable = false },
        .{ .name = "text", .physical_type = .byte_array, .nullable = false },
    };
    var writer = try zparq.writer.Writer.init(gpa, &output.writer, &fields, .{ .compression = .snappy, .max_page_rows = 1 << 24, .max_page_bytes = 1 << 28 });
    defer writer.deinit();
    for ([_]usize{ 100_000, 600_000, 1_000_000 }) |rows| {
        var numbers: zparq.ColumnChunk = .{ .physical_type = .int64, .len = rows, .value_count = rows, .row_count = rows };
        defer numbers.deinit(gpa);
        var texts: zparq.ColumnChunk = .{ .physical_type = .byte_array, .len = rows, .value_count = rows, .row_count = rows };
        defer texts.deinit(gpa);
        try texts.offsets.append(gpa, 0);
        for (0..rows) |i| {
            try numbers.value_bytes.appendSlice(gpa, std.mem.asBytes(&@as(i64, @intCast(i * i % 1_000_003))));
            var text: [8]u8 = undefined;
            try texts.bytes.appendSlice(gpa, std.fmt.bufPrint(&text, "row {d}", .{i % 1000}) catch unreachable);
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

/// Whether the file input refuses a file the buffer input refused, with the same
/// error. A file the file input opens, or refuses differently, is a mismatch.
fn refusalAgrees(buffer_error: anyerror, file_error: ?anyerror) bool {
    const err = file_error orelse return false;
    return err == buffer_error;
}

fn sources(w: *Io.Writer, gpa: Allocator, io: Io, path: []const u8, bytes: []const u8) !bool {
    var from_buffer = zparq.openBuffer(gpa, bytes, .{}) catch |err| {
        try passOom(err);
        const file = Io.Dir.cwd().openFile(io, path, .{}) catch |open_err| {
            try w.print("FAIL\t{s}\tbuffer refuses ({t}), file cannot be opened: {t}\n", .{ path, err, open_err });
            return false;
        };
        defer file.close(io);
        if (zparq.openFile(gpa, io, file, .{})) |opened| {
            var reopened = opened;
            reopened.deinit();
            try w.print("FAIL\t{s}\tbuffer refuses ({t}), file opens\n", .{ path, err });
            return false;
        } else |file_err| {
            try passOom(file_err);
            if (!refusalAgrees(err, file_err)) {
                try w.print("FAIL\t{s}\tbuffer refuses with {t}, file with {t}\n", .{ path, err, file_err });
                return false;
            }
            try w.print("pass\t{s}\trejected by both: {t}\n", .{ path, err });
            return true;
        }
    };
    defer from_buffer.deinit();
    const file = try Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    var from_file = zparq.openFile(gpa, io, file, .{}) catch |err| {
        try w.print("FAIL\t{s}\tbuffer opens, file fails: {t}\n", .{ path, err });
        return false;
    };
    defer from_file.deinit();
    var a: zparq.ColumnChunk = .{};
    defer a.deinit(gpa);
    var b: zparq.ColumnChunk = .{};
    defer b.deinit(gpa);
    var compared: usize = 0;
    for (from_buffer.metadata.row_groups, 0..) |_, group| {
        for (from_buffer.metadata.columns, 0..) |_, column| {
            inline for (.{ zparq.Layout.dense, zparq.Layout.spaced }) |layout| {
                const ra = from_buffer.readColumnInto(gpa, group, column, .{ .layout = layout }, &a);
                const rb = from_file.readColumnInto(gpa, group, column, .{ .layout = layout }, &b);
                if (ra) |_| {
                    if (rb) |_| {
                        if (!sameBatch(&a, &b)) {
                            try w.print("FAIL\t{s}\tgroup {d} column {d} {t}: buffer and file batches differ\n", .{ path, group, column, layout });
                            return false;
                        }
                        compared += 1;
                    } else |err| {
                        try w.print("FAIL\t{s}\tgroup {d} column {d}: buffer reads, file fails with {t}\n", .{ path, group, column, err });
                        return false;
                    }
                } else |err_a| {
                    if (rb) |_| {
                        try w.print("FAIL\t{s}\tgroup {d} column {d}: file reads, buffer fails with {t}\n", .{ path, group, column, err_a });
                        return false;
                    } else |err_b| if (err_a != err_b) {
                        try w.print("FAIL\t{s}\tgroup {d} column {d}: buffer {t}, file {t}\n", .{ path, group, column, err_a, err_b });
                        return false;
                    }
                }
            }
        }
    }
    const record_batches = (try recordsAgree(w, gpa, path, &from_buffer, &from_file)) orelse return false;
    try w.print("pass\t{s}\tbatches={d} record_batches={d}\n", .{ path, compared, record_batches });
    return true;
}

/// Both readers must return the same record batches at each batch size, or
/// fail with the same error at the same step. Returns the number of batches
/// compared, or null after printing the difference.
fn recordsAgree(w: *Io.Writer, gpa: Allocator, path: []const u8, buffer: *const zparq.Reader, file: *const zparq.Reader) !?usize {
    var batches: usize = 0;
    for ([_]usize{ default_batch_rows, 1 }) |max_rows| {
        const options: zparq.RecordBatchReaderOptions = .{ .max_rows = max_rows };
        var a = zparq.RecordBatchReader.init(gpa, buffer, options) catch |err| {
            try passOom(err);
            const file_err = if (zparq.RecordBatchReader.init(gpa, file, options)) |opened| {
                var stream = opened;
                stream.deinit();
                try w.print("FAIL\t{s}\trecords: buffer refuses ({t}), file opens\n", .{ path, err });
                return null;
            } else |e| e;
            try passOom(file_err);
            if (file_err != err) {
                try w.print("FAIL\t{s}\trecords: buffer refuses with {t}, file with {t}\n", .{ path, err, file_err });
                return null;
            }
            continue;
        };
        defer a.deinit();
        var b = zparq.RecordBatchReader.init(gpa, file, options) catch |err| {
            try passOom(err);
            try w.print("FAIL\t{s}\trecords: buffer opens, file fails with {t}\n", .{ path, err });
            return null;
        };
        defer b.deinit();
        while (true) {
            const next_a = a.next();
            const next_b = b.next();
            if (next_a) |batch_a| {
                const batch_b = next_b catch |err| {
                    try passOom(err);
                    try w.print("FAIL\t{s}\trecords: buffer reads, file fails with {t}\n", .{ path, err });
                    return null;
                };
                if (batch_a == null and batch_b == null) break;
                if (batch_a == null or batch_b == null or !sameRecordBatch(batch_a.?, batch_b.?)) {
                    try w.print("FAIL\t{s}\trecords: buffer and file record batches differ (batch {d}, {d} rows)\n", .{ path, batches, max_rows });
                    return null;
                }
                batches += 1;
            } else |err_a| {
                try passOom(err_a);
                if (next_b) |_| {
                    try w.print("FAIL\t{s}\trecords: buffer fails with {t}, file reads\n", .{ path, err_a });
                    return null;
                } else |err_b| {
                    try passOom(err_b);
                    if (err_a != err_b) {
                        try w.print("FAIL\t{s}\trecords: buffer fails with {t}, file with {t}\n", .{ path, err_a, err_b });
                        return null;
                    }
                    break;
                }
            }
        }
    }
    return batches;
}

/// One stream over every top-level field, at the default limits, must read
/// every row group of a file that every column reads on its own.
fn singleStream(w: *Io.Writer, gpa: Allocator, path: []const u8, bytes: []const u8) !bool {
    var reader = zparq.openBuffer(gpa, bytes, .{}) catch |err| {
        try passOom(err);
        try w.print("pass\t{s}\tnot opened: {t}\n", .{ path, err });
        return true;
    };
    defer reader.deinit();
    var stream = zparq.RecordBatchReader.init(gpa, &reader, .{}) catch |err| return refusedBySingleStream(w, gpa, path, &reader, err);
    defer stream.deinit();
    while (stream.next() catch |err| return refusedBySingleStream(w, gpa, path, &reader, err)) |_| {}
    try w.print("pass\t{s}\tone stream over every field reads every row group\n", .{path});
    return true;
}

fn refusedBySingleStream(w: *Io.Writer, gpa: Allocator, path: []const u8, reader: *zparq.Reader, err: anyerror) !bool {
    try passOom(err);
    if (!try everyColumnReads(gpa, reader)) {
        try w.print("pass\t{s}\tone stream over every field refuses ({t}); a column refuses on its own too\n", .{ path, err });
        return true;
    }
    try w.print("FAIL\t{s}\tone RecordBatchReader over all fields refuses the file ({t}), but every column reads on its own\n", .{ path, err });
    return false;
}

fn everyColumnReads(gpa: Allocator, reader: *zparq.Reader) !bool {
    var batch: zparq.ColumnChunk = .{};
    defer batch.deinit(gpa);
    for (reader.metadata.row_groups, 0..) |_, group| {
        for (reader.metadata.columns, 0..) |_, column| {
            reader.readColumnInto(gpa, group, column, .{ .layout = .spaced }, &batch) catch |err| {
                try passOom(err);
                return false;
            };
        }
    }
    return true;
}

/// Each float chunk that carries an nan_count statistic must decode to that many
/// NaN values (nulls are not values). FLOAT16 is a two-byte fixed-length column
/// annotated as such, read as IEEE binary16.
fn nanStatistics(w: *Io.Writer, gpa: Allocator, path: []const u8, bytes: []const u8) !Outcome {
    var reader = zparq.openBuffer(gpa, bytes, .{}) catch |err| {
        try passOom(err);
        return skipFile(w, path, "not opened, so no statistic was checked");
    };
    defer reader.deinit();
    var batch: zparq.ColumnChunk = .{};
    defer batch.deinit(gpa);
    var compared: usize = 0;
    var absent: usize = 0;
    var nans: usize = 0;
    var failed = false;
    for (reader.metadata.row_groups, 0..) |row_group, group| {
        for (reader.metadata.columns, 0..) |column, index| {
            const float16 = isFloat16(reader.metadata.schema, column);
            if (!float16 and column.physical_type != .float and column.physical_type != .double) continue;
            const expected = (row_group.columns[index].statistics orelse {
                absent += 1;
                continue;
            }).nan_count orelse {
                absent += 1;
                continue;
            };
            if (reader.readColumnInto(gpa, group, index, .{ .layout = .dense }, &batch)) |_| {} else |err| {
                try passOom(err);
                try w.print("FAIL\t{s}\tgroup {d} column {d}: cannot read: {t}\n", .{ path, group, index, err });
                failed = true;
                continue;
            }
            const decoded = try countNans(&batch, float16);
            compared += 1;
            nans += decoded;
            if (decoded != expected) {
                try w.print("FAIL\t{s}\tgroup {d} column {d}: {d} NaN values decoded, nan_count {d}\n", .{ path, group, index, decoded, expected });
                failed = true;
            }
        }
    }
    if (failed) return .fail;
    if (compared == 0) return skipFile(w, path, "no float chunk carries nan_count");
    try w.print("pass\t{s}\tnan_count equals the decoded NaNs in {d} chunks ({d} NaN values); {d} float chunks carry no statistic\n", .{ path, compared, nans, absent });
    return .pass;
}

fn isFloat16(schema: []const zparq.metadata.SchemaNode, column: zparq.metadata.Column) bool {
    if (column.physical_type != .fixed_len_byte_array or column.type_length != 2) return false;
    const logical = schema[column.node].logical_type orelse return false;
    return std.meta.activeTag(logical) == .float16;
}

/// The NaN values among the present values of a dense batch. A FLOAT16 batch holds
/// two little-endian bytes per value: a NaN has an all-ones exponent and a nonzero fraction.
fn countNans(batch: *const zparq.ColumnChunk, float16: bool) !usize {
    var nans: usize = 0;
    if (float16) {
        const halves = batch.value_bytes.items[0 .. batch.value_count * 2];
        for (0..batch.value_count) |i| {
            const bits = std.mem.readInt(u16, halves[2 * i ..][0..2], .little);
            if (bits & 0x7c00 == 0x7c00 and bits & 0x03ff != 0) nans += 1;
        }
        return nans;
    }
    switch (batch.physical_type) {
        .float => for (try batch.values(f32)) |value| {
            if (std.math.isNan(value)) nans += 1;
        },
        .double => for (try batch.values(f64)) |value| {
            if (std.math.isNan(value)) nans += 1;
        },
        else => unreachable,
    }
    return nans;
}

fn sameRecordBatch(a: *const zparq.RecordBatch, b: *const zparq.RecordBatch) bool {
    if (a.rows != b.rows or a.columns.len != b.columns.len) return false;
    for (a.columns, b.columns) |x, y| if (!sameView(x, y)) return false;
    return true;
}

/// A flat view is compared row by row, since its two batches may differ outside
/// the view. A repeated view holds only its own entries, so it compares whole.
fn sameView(a: zparq.ColumnView, b: zparq.ColumnView) bool {
    if (a.len != b.len or a.batch.physical_type != b.batch.physical_type) return false;
    if (a.batch.max_repetition_level > 0) return sameBatch(a.batch, b.batch);
    for (0..a.len) |i| {
        if (a.isNull(i) != b.isNull(i)) return false;
        if (!a.isNull(i) and !sameSlot(a.batch, a.offset + i, b.batch, b.offset + i)) return false;
    }
    return true;
}

fn sameBatch(a: *const zparq.ColumnChunk, b: *const zparq.ColumnChunk) bool {
    if (a.physical_type != b.physical_type or a.len != b.len or a.null_entries != b.null_entries) return false;
    if (a.valueCount() != b.valueCount()) return false;
    if (!std.mem.eql(u8, std.mem.sliceAsBytes(a.definitionLevels() orelse &.{}), std.mem.sliceAsBytes(b.definitionLevels() orelse &.{}))) return false;
    if (!std.mem.eql(u8, std.mem.sliceAsBytes(a.repetitionLevels() orelse &.{}), std.mem.sliceAsBytes(b.repetitionLevels() orelse &.{}))) return false;
    for (0..a.valueCount()) |i| {
        if (a.isNull(i) != b.isNull(i)) return false;
        if (a.isNull(i)) continue;
        if (!sameSlot(a, i, b, i)) return false;
    }
    return true;
}

/// Whether slot `i` of `a` and slot `j` of `b` hold the same value bytes.
fn sameSlot(a: *const zparq.ColumnChunk, i: usize, b: *const zparq.ColumnChunk, j: usize) bool {
    return switch (a.physical_type) {
        .boolean => a.boolean(i) == b.boolean(j),
        .byte_array, .fixed_len_byte_array => std.mem.eql(u8, a.byteArray(i), b.byteArray(j)),
        .int32 => eqlAt(i32, a, i, b, j),
        .int64 => eqlAt(i64, a, i, b, j),
        .float => eqlAt(f32, a, i, b, j),
        .double => eqlAt(f64, a, i, b, j),
        .int96 => eqlAt([12]u8, a, i, b, j),
        _ => false,
    };
}

fn eqlAt(comptime T: type, a: *const zparq.ColumnChunk, i: usize, b: *const zparq.ColumnChunk, j: usize) bool {
    const va = a.values(T) catch return false;
    const vb = b.values(T) catch return false;
    return std.mem.eql(u8, std.mem.asBytes(&va[i]), std.mem.asBytes(&vb[j]));
}

test "[unit] - run: a command with no file is incomplete, not a pass" {
    const init: std.process.Init = .{
        .minimal = undefined,
        .arena = undefined,
        .gpa = std.testing.allocator,
        .io = std.testing.io,
        .environ_map = undefined,
        .preopens = undefined,
    };
    try std.testing.expectEqual(@as(u8, 3), try run(init, &.{"leaks"}));
    try std.testing.expectEqual(@as(u8, 3), try run(init, &.{ "leaks", "--max-failures", "5" }));
}

test "[unit] - failurePoint: points are increasing and end on the final allocation" {
    for (1..200) |allocations| {
        for (1..allocations + 1) |points| {
            var previous: ?usize = null;
            for (0..points) |i| {
                const index = failurePoint(i, points, allocations);
                try std.testing.expect(index < allocations);
                if (previous) |last| try std.testing.expect(index > last);
                previous = index;
            }
            try std.testing.expectEqual(allocations - 1, previous.?);
        }
    }
    try std.testing.expectEqual(@as(usize, 42), failurePoint(39, 40, 43));
}

test "[unit] - sameView: an altered value in a flat view is a difference" {
    var first: zparq.ColumnChunk = .{ .physical_type = .int32, .len = 2, .value_count = 2, .row_count = 2 };
    defer first.deinit(std.testing.allocator);
    var second: zparq.ColumnChunk = .{ .physical_type = .int32, .len = 2, .value_count = 2, .row_count = 2 };
    defer second.deinit(std.testing.allocator);
    try first.value_bytes.appendSlice(std.testing.allocator, &.{ 1, 0, 0, 0, 2, 0, 0, 0 });
    try second.value_bytes.appendSlice(std.testing.allocator, &.{ 1, 0, 0, 0, 2, 0, 0, 0 });
    try std.testing.expect(sameView(.{ .batch = &first, .offset = 0, .len = 2 }, .{ .batch = &second, .offset = 0, .len = 2 }));
    second.value_bytes.items[4] = 3;
    try std.testing.expect(!sameView(.{ .batch = &first, .offset = 0, .len = 2 }, .{ .batch = &second, .offset = 0, .len = 2 }));
}

test "[unit] - countNans: float NaNs count, infinities do not" {
    var batch: zparq.ColumnChunk = .{ .physical_type = .float, .value_count = 3 };
    defer batch.deinit(std.testing.allocator);
    const values = [3]f32{ std.math.nan(f32), std.math.inf(f32), 1.5 };
    try batch.value_bytes.appendSlice(std.testing.allocator, std.mem.sliceAsBytes(&values));
    try std.testing.expectEqual(@as(usize, 1), try countNans(&batch, false));
}

test "[unit] - countNans: a float16 NaN has a nonzero fraction, infinity does not" {
    var batch: zparq.ColumnChunk = .{ .physical_type = .fixed_len_byte_array, .value_count = 4 };
    defer batch.deinit(std.testing.allocator);
    try batch.value_bytes.appendSlice(std.testing.allocator, &.{ 0x01, 0x7c, 0x00, 0x7c, 0x01, 0xfc, 0xff, 0x7f });
    try std.testing.expectEqual(@as(usize, 3), try countNans(&batch, true));
}

test "[unit] - refusalAgrees: a file must be refused with the buffer's error" {
    try std.testing.expect(refusalAgrees(error.InvalidMagic, error.InvalidMagic));
    try std.testing.expect(!refusalAgrees(error.InvalidMagic, error.InvalidThrift));
    try std.testing.expect(!refusalAgrees(error.InvalidMagic, null));
}
