//! Random tables, written and read back, and compared with their source.
//!
//!   validate random --seed N [--cases C] [--part K/N] [--keep DIR] [--case I]
//!
//! A case makes Arrow arrays of a random schema (`tests/random_arrays.zig`) and writes them with
//! `RecordWriter` under random options, twice: the same rows in other slices must make the same
//! file. It reads the file from memory or as a file, with record streams of random options:
//! some fields or leaves, some rows, a filter, and byte arrays as dictionaries or views. A row
//! group is read at once too, and each flat column by a cursor. Every value is compared with
//! the source, which `random/cells.zig` reads from the Arrow buffers, so that a fault which
//! writing and reading share shows too. So are the types, and the counts and bounds that the
//! file states for its column chunks and pages. A row that a filter leaves out must not match
//! it. Some arrays are compared only after later ones have been read, which must not change
//! them. One field is also imported and exported by itself.
//!
//! Then the table takes one more way: through Arrow IPC, or from what was read into a second
//! file, by `Writer`, `BufferedWriter`, or `RecordWriter`. That file is read and compared like
//! the first. In one case of ten the source is broken. A writer may refuse it, and otherwise
//! must write what can be seen of it.
//!
//! The case's number and the seed make the same case again (`--case`). A case also fails when
//! it leaks, or frees what it does not hold. With --keep, DIR gets the first file of each case
//! that has a sound source, and the source beside it as an Arrow IPC file, for the readers of
//! checks/random_check.py.

const std = @import("std");
const zparq = @import("zparq");

const ipc = @import("random/ipc.zig");
const read = @import("random/read.zig");
const write = @import("random/write.zig");
const Case = @import("random/case.zig").Case;
const Ledger = @import("ledger.zig").Ledger;
const Source = @import("random/source.zig").Source;
const Totals = @import("random/case.zig").Totals;

const Io = std.Io;
const Output = Io.Writer.Allocating;

pub const Options = struct {
    seed: u64 = 1,
    cases: u64 = 1000,
    part: u64 = 0,
    parts: u64 = 1,
    keep: ?[]const u8 = null,
    case: ?u64 = null,
};

pub fn run(io: Io, w: *Io.Writer, options: Options) !u8 {
    var ledger: Ledger = .{};
    defer ledger.deinit();
    var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena.deinit();
    const descriptor: isize = @bitCast(std.os.linux.memfd_create("table", 0));
    if (descriptor < 0) return error.NoMemoryFile;
    const file: Io.File = .{ .handle = @intCast(descriptor), .flags = .{ .nonblocking = false } };
    defer file.close(io);
    var totals: Totals = .{};
    var failures: usize = 0;
    var number = options.case orelse options.part;
    while (number < options.cases or options.case != null) : (number += options.parts) {
        _ = arena.reset(.retain_capacity);
        var prng = std.Random.DefaultPrng.init(std.hash.Wyhash.hash(options.seed, std.mem.asBytes(&number)));
        var case: Case = .{ .io = io, .file = file, .gpa = ledger.allocator(), .arena = arena.allocator(), .random = prng.random(), .totals = &totals };
        check(&case, if (options.keep) |directory| .{ .directory = directory, .number = number } else null) catch |err| {
            failures += 1;
            try w.print("FAIL\trandom\tcase {d} of seed {d}: {s}{s}\n", .{ number, options.seed, case.step, if (err == error.Failed) case.what else @errorName(err) });
        };
        if (!ledger.settle()) {
            failures += 1;
            try w.print("FAIL\trandom\tcase {d} of seed {d}: {s}leak or wrong free\n", .{ number, options.seed, case.step });
        }
        try w.flush();
        totals.cases += 1;
        if (options.case != null or failures >= 20) break;
    }
    try w.print("{s}\trandom\tseed={d} cases={d} refused={d} files={d} rows={d} skipped={d} failures={d}\n", .{ if (failures == 0) "pass" else "FAIL", options.seed, totals.cases, totals.refused, totals.files, totals.rows, totals.skipped, failures });
    // A run that wrote no file checked nothing.
    return if (failures > 0) 1 else if (totals.files == 0) 3 else 0;
}

const Keep = struct { directory: []const u8, number: u64 };

fn check(case: *Case, keep: ?Keep) !void {
    const random = case.random;
    const nested = random.boolean();
    const long = case.oneIn(20);
    case.source = try .make(case, nested, long);
    const sound = case.source.sound;
    if (sound) try read.compareImport(case);

    var first: Output = .init(case.gpa);
    defer first.deinit();
    const options: zparq.writer.RecordWriterOptions = .{
        .writer = write.chooseOptions(case, long),
        .max_group_rows = case.usually(1 << 20, 1, 300),
        .max_group_bytes = case.usually(1 << 26, 3000, 60_000),
    };
    const ends_group = try case.arena.alloc(bool, case.source.arrays.len);
    for (ends_group) |*ends| ends.* = case.oneIn(8);
    try case.at("RecordWriter ({s}, group {d} rows, {d} bytes)", .{ try write.describe(case, options.writer), options.max_group_rows, options.max_group_bytes });
    const written = case.step;
    write.source(case, &first.writer, options, ends_group) catch |err| {
        // One row may count for more than the smallest group.
        if (sound and (err != error.GroupTooLarge or options.max_group_bytes == 1 << 26)) return err;
        case.totals.refused += 1;
        return;
    };
    case.totals.files += 1;
    case.totals.rows += case.source.rows.len;
    try read.compare(case, first.written(), written, options.writer);
    if (keep) |where| if (sound) try keepFiles(case, where, first.written());

    var second: Output = .init(case.gpa);
    defer second.deinit();
    try case.at("{s}written in other slices", .{written});
    try write.source(case, &second.writer, options, ends_group);
    if (!std.mem.eql(u8, first.written(), second.written())) return case.fail("the file differs", .{});
    second.clearRetainingCapacity();

    var reader = try zparq.openBuffer(case.gpa, first.written(), .{});
    defer reader.deinit();
    if (sound and random.boolean()) try ipc.compare(case, &reader, written);

    const again = write.chooseOptions(case, long);
    const described = try write.describe(case, again);
    case.totals.files += 1;
    switch (random.uintLessThan(u8, 6)) {
        0 => {
            try case.at("{s}read and written by RecordWriter ({s})", .{ written, described });
            try write.records(case, &reader, &second.writer, again);
        },
        1 => if (sound) {
            try case.at("Arrow IPC written by RecordWriter ({s})", .{described});
            try write.ipcStream(case, &second.writer, again);
        } else return,
        2, 3 => if (!nested) {
            try case.at("{s}read and written by BufferedWriter ({s})", .{ written, described });
            try write.buffered(case, &reader, &second.writer, again);
            return read.compareColumns(case, &reader, second.written());
        } else {
            try case.at("{s}read and written by Writer ({s})", .{ written, described });
            try write.columns(case, &reader, &second.writer, again);
        },
        else => {
            try case.at("{s}read and written by Writer ({s})", .{ written, described });
            try write.columns(case, &reader, &second.writer, again);
        },
    }
    try read.compare(case, second.written(), case.step, again);
}

/// The file and its source, for other readers.
fn keepFiles(case: *Case, where: Keep, bytes: []const u8) !void {
    try case.at("keeping the case", .{});
    var directory = try Io.Dir.cwd().openDir(case.io, where.directory, .{});
    defer directory.close(case.io);
    try directory.writeFile(case.io, .{ .sub_path = try std.fmt.allocPrint(case.arena, "{d}.parquet", .{where.number}), .data = bytes });
    var out: Output = .init(case.gpa);
    defer out.deinit();
    try ipc.writeSource(case, zparq.ipc.FileWriter, &out.writer);
    try directory.writeFile(case.io, .{ .sub_path = try std.fmt.allocPrint(case.arena, "{d}.arrow", .{where.number}), .data = out.written() });
}
