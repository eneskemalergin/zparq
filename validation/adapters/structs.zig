//! Commands for tables of Zig structs.
//!
//! `struct-write` writes one table in three ways: from structs, from slices of their fields, and
//! from Arrow arrays that are ready, which is the work of a `RecordWriter` alone. What a
//! `TableWriter` costs is the difference. The rows are those of a protein table: names that come
//! again, numbers with nulls, and a state. A block of them is made before the write, and written
//! as often as `--blocks` says. All three ways give the same bytes.
//!
//! `struct-read` reads one of two real files into the struct of its rows: taxi trips, which are
//! flat, or events with lists, a map, and structs.

const std = @import("std");
const zparq = @import("zparq");

const support = @import("../support.zig");

pub const commands = [_]support.Command{
    .{ .name = "struct-write", .run = write, .usage = "rows|columns|arrays [--blocks N]" },
    .{ .name = "struct-read", .run = read, .usage = "trips|events FILE" },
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

const Trip = struct {
    VendorID: ?i32,
    tpep_pickup_datetime: ?i64,
    tpep_dropoff_datetime: ?i64,
    passenger_count: ?i64,
    trip_distance: ?f64,
    RatecodeID: ?i64,
    store_and_fwd_flag: ?enum { Y, N },
    PULocationID: ?i32,
    DOLocationID: ?i32,
    payment_type: ?i64,
    fare_amount: ?f64,
    extra: ?f64,
    mta_tax: ?f64,
    tip_amount: ?f64,
    tolls_amount: ?f64,
    improvement_surcharge: ?f64,
    total_amount: ?f64,
    congestion_surcharge: ?f64,
    Airport_fee: ?f64,
};

const Event = struct {
    event_id: ?i64,
    ts: ?i64,
    tags: ?[]const ?[]const u8,
    attributes: ?[]const struct { key: []const u8, value: ?[]const u8 },
    user: ?struct { id: ?i64, country: ?[]const u8, score: ?f64 },
    items: ?[]const ?struct { sku: ?[]const u8, qty: ?i32 },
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

fn read(init: std.process.Init, args: *support.Arguments, out: *std.Io.Writer) !u8 {
    const table = try args.take([]const u8);
    var input: support.Input = try .open(init, try args.take([]const u8));
    defer input.close();
    const rows = if (support.is(table, "trips")) try count(Trip, init.gpa, &input.reader) else if (support.is(table, "events")) try count(Event, init.gpa, &input.reader) else return error.Usage;
    try out.print("rows={d}\n", .{rows});
    return 0;
}

fn count(comptime Row: type, gpa: std.mem.Allocator, reader: *const zparq.Reader) !usize {
    var table: zparq.TableReader(Row) = try .init(gpa, reader, .{});
    defer table.deinit();
    var rows: usize = 0;
    while (try table.next()) |block| rows += block.len;
    return rows;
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
