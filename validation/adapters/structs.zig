//! A command that writes one table in three ways: from Zig structs, from slices of their fields,
//! and from Arrow arrays that are ready, which is the work of a `RecordWriter` alone. What a
//! `TableWriter` costs is the difference.
//!
//! The rows are those of a protein table: names that come again, numbers with nulls, and a state.
//! A block of them is made before the write, and written as often as `--blocks` says. All three
//! ways give the same bytes, so the size that the command prints is the same.

const std = @import("std");
const zparq = @import("zparq");

const support = @import("../support.zig");

pub const commands = [_]support.Command{
    .{ .name = "struct-write", .run = write, .usage = "rows|columns|arrays [--blocks N]" },
};

const Quant = struct {
    protein: []const u8,
    gene: ?[]const u8,
    sample: []const u8,
    intensity: ?f64,
    precision: ?f32,
    state: enum { measured, transferred, missing },
    evidence: i64,
    direct: bool,
};

const block_rows = 65_536;

const no_limit: zparq.writer.RecordWriterOptions = .{ .max_group_bytes = std.math.maxInt(usize) };

fn write(init: std.process.Init, args: *support.Arguments, out: *std.Io.Writer) !u8 {
    const arena = init.arena.allocator();
    const options = try args.options(struct { blocks: usize = 32 });
    const way = try args.take([]const u8);
    var rows: std.MultiArrayList(Quant) = .empty;
    try rows.ensureTotalCapacity(arena, block_rows);
    var prng: std.Random.DefaultPrng = .init(7);
    for (0..block_rows) |i| rows.appendAssumeCapacity(try quant(arena, prng.random(), i));
    const listed = try arena.alloc(Quant, block_rows);
    for (listed, 0..) |*row, i| row.* = rows.get(i);
    const slice = rows.slice();

    var sink: std.Io.Writer.Discarding = .init(&.{});
    var table: zparq.writer.TableWriter(Quant) = try .init(init.gpa, &sink.writer, no_limit);
    defer table.deinit();
    if (support.is(way, "rows")) {
        for (0..options.blocks) |_| try table.appendSlice(listed);
    } else if (support.is(way, "columns")) {
        for (0..options.blocks) |_| try table.appendColumns(.{
            .protein = slice.items(.protein),
            .gene = slice.items(.gene),
            .sample = slice.items(.sample),
            .intensity = slice.items(.intensity),
            .precision = slice.items(.precision),
            .state = slice.items(.state),
            .evidence = slice.items(.evidence),
            .direct = slice.items(.direct),
        });
    } else if (support.is(way, "arrays")) {
        return writeArrays(init, listed, options.blocks, out);
    } else return error.Usage;
    try table.finish();
    try out.print("bytes={d}\n", .{sink.fullCount()});
    return 0;
}

fn writeArrays(init: std.process.Init, rows: []const Quant, blocks: usize, out: *std.Io.Writer) !u8 {
    var file: std.Io.Writer.Allocating = .init(init.gpa);
    defer file.deinit();
    var table: zparq.writer.TableWriter(Quant) = try .init(init.gpa, &file.writer, no_limit);
    defer table.deinit();
    try table.appendSlice(rows);
    try table.finish();
    var reader = try zparq.openBuffer(init.gpa, file.written(), .{});
    defer reader.deinit();
    var block = try zparq.readRowGroup(init.gpa, &reader, 0);
    defer block.deinit();

    var sink: std.Io.Writer.Discarding = .init(&.{});
    var writer: zparq.writer.RecordWriter = try .init(init.gpa, &sink.writer, &block.schema, no_limit);
    defer writer.deinit();
    for (0..blocks) |_| try writer.writeArray(&block.array);
    try writer.finish();
    try out.print("bytes={d}\n", .{sink.fullCount()});
    return 0;
}

fn quant(arena: std.mem.Allocator, random: std.Random, i: usize) !Quant {
    const missing = random.uintLessThan(u8, 10) == 0;
    const protein = i / 200;
    return .{
        .protein = try std.fmt.allocPrint(arena, "P{d:0>5}", .{protein}),
        .gene = if (protein % 9 == 0) null else try std.fmt.allocPrint(arena, "GENE{d}", .{protein}),
        .sample = try std.fmt.allocPrint(arena, "sample_{d}", .{i % 200}),
        .intensity = if (missing) null else @exp2(20 + 4 * random.floatNorm(f64)),
        .precision = if (missing) null else random.float(f32),
        .state = if (missing) .missing else if (random.boolean()) .measured else .transferred,
        .evidence = random.uintLessThan(u32, 30),
        .direct = random.boolean(),
    };
}
