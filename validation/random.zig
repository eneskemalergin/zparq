//! `random` writes tables of random types and values, and reads them back. The seed and the number
//! of a case make the same case again.
//!
//! A case writes its source twice, in other slices, which must give the same bytes. It reads the
//! file on every path, and compares each value with the source, which `cells.zig` reads from the
//! Arrow buffers. So a fault that writing and reading share shows too. Then the table goes one more
//! way: through Arrow IPC, or by another writer into a second file, which is read like the first.
//!
//! One source in ten is broken. A writer may refuse it, and otherwise writes what can be seen of
//! it.

const std = @import("std");
const zparq = @import("zparq");

const ipc = @import("random/ipc.zig");
const read = @import("random/read.zig");
const support = @import("support.zig");
const write = @import("random/write.zig");
const Case = @import("random/case.zig").Case;
const Ledger = @import("ledger.zig").Ledger;
const Source = @import("random/source.zig").Source;

const Io = std.Io;
const Output = Io.Writer.Allocating;

pub const commands = [_]support.Command{.{ .name = "random", .run = run, .usage =
    \\--seed N [--cases N] [--part K/N] [--keep DIR] [--case I]
    \\  writes random tables and reads them back. DIR gets both files of each sound case, the source
    \\  as an Arrow IPC file, and the options of the files as JSON, for other readers
}};

const Options = struct {
    seed: u64 = 1,
    cases: u64 = 1000,
    part: support.Part = .{},
    keep: ?[]const u8 = null,
    case: ?u64 = null,
};

const most_failures = 20;
const ample_group_bytes = 1 << 26;

fn run(init: std.process.Init, args: *support.Arguments, out: *Io.Writer) !u8 {
    const io = init.io;
    const options = try args.options(Options);
    if (args.rest.len > 0) return error.Usage;
    var ledger: Ledger = .{};
    defer ledger.deinit();
    var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
    defer arena.deinit();
    const descriptor: isize = @bitCast(std.os.linux.memfd_create("table", 0));
    if (descriptor < 0) return error.NoMemoryFile;
    const file: Io.File = .{ .handle = @intCast(descriptor), .flags = .{ .nonblocking = false } };
    defer file.close(io);

    var totals: Case.Totals = .{};
    var cases: u64 = 0;
    var failures: usize = 0;
    var number = options.case orelse options.part.index;
    while (number < options.cases or options.case != null) : (number += options.part.count) {
        _ = arena.reset(.retain_capacity);
        var prng = std.Random.DefaultPrng.init(std.hash.Wyhash.hash(options.seed, std.mem.asBytes(&number)));
        var case: Case = .{ .io = io, .file = file, .gpa = ledger.allocator(), .arena = arena.allocator(), .random = prng.random(), .totals = &totals };
        const problem: ?[]const u8 = if (check(&case, options.keep, number)) null else |err| if (err == error.Failed) case.what else @errorName(err);
        const leak: ?[]const u8 = if (ledger.settle()) null else "leak or wrong free";
        if (problem orelse leak) |what| {
            failures += 1;
            try out.print("FAIL\trandom\tcase {d} of seed {d}: {s}{s}\n", .{ number, options.seed, case.step, what });
            try out.flush();
        }
        cases += 1;
        if (options.case != null or failures == most_failures) break;
    }
    try out.print("{s}\trandom\tseed={d} cases={d} refused={d} files={d} rows={d} skipped={d} failures={d}\n", .{ if (failures == 0) "pass" else "FAIL", options.seed, cases, totals.refused, totals.files, totals.rows, totals.skipped, failures });
    return if (failures > 0) 1 else if (totals.files == 0) 3 else 0;
}

fn check(case: *Case, keep: ?[]const u8, number: u64) !void {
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
        .max_group_bytes = case.usually(ample_group_bytes, 3000, 60_000),
    };
    const ends_group = try case.arena.alloc(bool, case.source.arrays.len);
    for (ends_group) |*ends| ends.* = case.oneIn(8);
    try case.at("RecordWriter ({s}, group {d} rows, {d} bytes)", .{ try write.describe(case, options.writer), options.max_group_rows, options.max_group_bytes });
    const written = case.step;
    write.source(case, &first.writer, options, ends_group) catch |err| {
        if (sound and (err != error.GroupTooLarge or options.max_group_bytes == ample_group_bytes)) return err;
        case.totals.refused += 1;
        return;
    };
    case.totals.files += 1;
    case.totals.rows += case.source.rows.len;
    try read.compare(case, first.written(), written, options.writer);

    var second: Output = .init(case.gpa);
    defer second.deinit();
    try case.at("{s}written in other slices", .{written});
    try write.source(case, &second.writer, options, ends_group);
    if (!std.mem.eql(u8, first.written(), second.written())) return case.fail("the file differs", .{});
    second.clearRetainingCapacity();

    var reader = try zparq.openBuffer(case.gpa, first.written(), .{});
    defer reader.deinit();
    if (sound and random.boolean()) try ipc.compare(case, &reader, written);

    var again = write.chooseOptions(case, long);
    const Way = enum { records, ipc_stream, buffered, columns };
    const way: Way = switch (random.uintLessThan(u8, 6)) {
        0 => .records,
        1 => .ipc_stream,
        2, 3 => if (nested) .columns else .buffered,
        else => .columns,
    };
    if (way == .ipc_stream and !sound) return;
    if (way == .columns) again.columns = try write.chooseColumns(case, &reader);
    case.totals.files += 1;
    try case.at("{s}written again as {t} ({s})", .{ written, way, try write.describe(case, again) });
    switch (way) {
        .records => try write.records(case, &reader, &second.writer, again),
        .ipc_stream => try write.ipcStream(case, &second.writer, again),
        .buffered => try write.buffered(case, &reader, &second.writer, again),
        .columns => try write.columns(case, &reader, &second.writer, again),
    }
    if (way == .buffered) try read.compareColumns(case, &reader, second.written()) else try read.compare(case, second.written(), case.step, again);
    if (keep) |directory| if (sound) try keepFiles(case, directory, number, .{ first.written(), second.written() }, .{ .{ .way = "records", .options = options.writer }, .{ .way = @tagName(way), .options = again } });
}

fn keepFiles(case: *Case, path: []const u8, number: u64, files: [2][]const u8, told: anytype) !void {
    try case.at("keeping the case", .{});
    var directory = try Io.Dir.cwd().openDir(case.io, path, .{});
    defer directory.close(case.io);
    var source: Output = .init(case.gpa);
    defer source.deinit();
    try ipc.writeSource(case, zparq.ipc.FileWriter, &source.writer);
    const names = [_][]const u8{ "first.parquet", "second.parquet", "arrow", "json" };
    const json = try std.json.Stringify.valueAlloc(case.arena, told, .{});
    for (names, [_][]const u8{ files[0], files[1], source.written(), json }) |name, bytes| {
        try directory.writeFile(case.io, .{ .sub_path = try std.fmt.allocPrint(case.arena, "{d}.{s}", .{ number, name }), .data = bytes });
    }
}
