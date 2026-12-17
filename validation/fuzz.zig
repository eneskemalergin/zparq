//! `fuzz` damages files and reads them, thousands of times a second. A case changes one to three
//! places of one file, one case in five in its footer, and every second case is read without the
//! checksums of its pages, so that damage gets past them. The seed and the number of a case give
//! the same damage again.
//!
//! A read must not leak, free what it does not hold, take too long or too much memory, or hand out
//! an array that is not `sound`. To refuse a damaged file is right, and so is every column that
//! reads as in the undamaged one. A column that reads otherwise may be right too, since damage can
//! make other values, so other readers judge a few cases of each kind. Cases are of one kind when
//! the same became of each of their columns.

const std = @import("std");
const zparq = @import("zparq");

const cells = @import("cells.zig");
const support = @import("support.zig");
const Ledger = @import("ledger.zig").Ledger;

const Allocator = std.mem.Allocator;
const Io = std.Io;
const RecordBatchReader = zparq.RecordBatchReader;
const Wyhash = std.hash.Wyhash;
const arrow = zparq.arrow;

pub const commands = [_]support.Command{.{ .name = "fuzz", .run = run, .usage =
    \\--seed N --seconds S [--part K/N] [--keep DIR] [--case I] FILE...
    \\  reads damaged copies of the files for S seconds. DIR gets the cases that other readers
    \\  have to judge: cases-K.tsv lists them, and at-K names the case being read, so that a
    \\  crash can be run again by its number and the seed
}};

const kept_per_kind = 2;
const most_kept = 150;
const most_bytes = 512 * 1024 * 1024;
const most_seconds = 5;
const clock: Io.Clock = .awake;

const Options = struct {
    seed: u64 = 1,
    seconds: u64 = 10,
    part: support.Part = .{},
    keep: ?[]const u8 = null,
    case: ?u64 = null,
};

const Verdict = struct {
    whole: u64,
    shape: u64 = 0,

    const error_bit: u64 = 1 << 63;

    fn of(whole: Wyhash, shape: Wyhash) Verdict {
        var hashes = .{ whole, shape };
        return .{ .whole = hashes[0].final() & ~error_bit, .shape = hashes[1].final() };
    }

    fn failed(err: anyerror) Verdict {
        return .{ .whole = error_bit | @intFromError(err) };
    }

    fn isError(verdict: Verdict) bool {
        return verdict.whole & error_bit != 0;
    }
};

const Kind = enum {
    parquet,
    ipc_file,
    ipc_stream,

    fn of(bytes: []const u8) Kind {
        if (std.mem.startsWith(u8, bytes, "ARROW1")) return .ipc_file;
        return if (std.mem.startsWith(u8, bytes, "\xff\xff\xff\xff")) .ipc_stream else .parquet;
    }
};

const Input = struct {
    path: []const u8,
    kind: Kind,
    bytes: []const u8,
    columns: []const Verdict,
    records: []const Verdict,
};

fn run(init: std.process.Init, args: *support.Arguments, out: *Io.Writer) !u8 {
    const gpa = init.gpa;
    const io = init.io;
    const arena = init.arena.allocator();
    const options = try args.options(Options);
    if (args.rest.len == 0) return error.Usage;
    var ledger: Ledger = .{};
    defer ledger.deinit();

    const inputs = try arena.alloc(Input, args.rest.len);
    for (inputs, args.rest) |*input, path| {
        const bytes = try Io.Dir.cwd().readFileAlloc(io, path, arena, .unlimited);
        var found: Found = .{};
        const kind: Kind = .of(bytes);
        read(ledger.allocator(), gpa, kind, bytes, true, &found) catch return error.OutOfMemory;
        defer found.deinit(gpa);
        if (!ledger.settle()) return error.UndamagedFileLeaks;
        input.* = .{ .path = path, .kind = kind, .bytes = bytes, .columns = try arena.dupe(Verdict, found.columns.items), .records = try arena.dupe(Verdict, found.records.items) };
    }

    var keeper: ?Keeper = if (options.keep) |directory| try .init(gpa, io, directory, options.part.index) else null;
    defer if (keeper) |*open| open.deinit();
    var damaged: std.ArrayList(u8) = .empty;
    defer damaged.deinit(gpa);
    var changes: std.ArrayList(u8) = .empty;
    defer changes.deinit(gpa);
    var found: Found = .{};
    defer found.deinit(gpa);

    var totals: struct { cases: u64 = 0, refused: u64 = 0, same: u64 = 0, changed: u64 = 0, failed: u64 = 0 } = .{};
    const start: Io.Timestamp = .now(io, clock);
    var case = options.case orelse options.part.index;
    while (true) : (case += options.part.count) {
        if (options.case == null and start.untilNow(io, clock).toSeconds() >= options.seconds) break;
        const before: Io.Timestamp = .now(io, clock);
        var prng = std.Random.DefaultPrng.init(Wyhash.hash(options.seed, std.mem.asBytes(&std.mem.nativeToLittle(u64, case))));
        const random = prng.random();
        const input = &inputs[random.uintLessThan(usize, inputs.len)];
        changes.clearRetainingCapacity();
        try damage(gpa, random, input.bytes, &damaged, &changes);
        if (keeper) |*open| try open.enter(case);

        ledger.peak = 0;
        const checked = random.boolean();
        read(ledger.allocator(), gpa, input.kind, damaged.items, checked, &found) catch return error.OutOfMemory;
        totals.cases += 1;
        const peak = ledger.peak;
        const failure: ?[]const u8 = if (!ledger.settle())
            "a leak or a wrong free"
        else if (peak > most_bytes)
            "more memory than the limits allow"
        else if (before.untilNow(io, clock).toSeconds() >= most_seconds)
            "a read that takes too long"
        else if (found.refused_output) |err|
            @errorName(err)
        else
            null;
        if (failure) |reason| {
            totals.failed += 1;
            try out.print("FAIL\tcase {d}\t{s} ({d} MiB)\t{s}{s}\n", .{ case, reason, peak >> 20, input.path, changes.items });
        }
        const columns = differs(input.columns, found.columns.items);
        const records = differs(input.records, found.records.items);
        if (columns or records) {
            totals.changed += 1;
            const reads = if (!records) "columns" else if (!columns) "records" else "both";
            if (keeper) |*open| if (checked) try open.offer(case, input, &found, reads, damaged.items, changes.items);
        } else if (found.readable == 0) totals.refused += 1 else totals.same += 1;
        if (options.case != null) break;
    }
    try out.print("cases={d} failures={d} refused={d} same={d} changed={d} kept={d}\n", .{ totals.cases, totals.failed, totals.refused, totals.same, totals.changed, if (keeper) |open| open.kept else 0 });
    if (totals.cases == 0) return 3;
    return if (totals.failed > 0) 1 else 0;
}

fn differs(original: []const Verdict, now: []const Verdict) bool {
    for (now, 0..) |verdict, i| {
        if (verdict.isError()) continue;
        if (i >= original.len or original[i].whole != verdict.whole) return true;
    }
    return false;
}

const Found = struct {
    columns: std.ArrayList(Verdict) = .empty,
    records: std.ArrayList(Verdict) = .empty,
    readable: usize = 0,
    refused_output: ?anyerror = null,
    output: std.ArrayList(u8) = .empty,

    fn refusedByWriter(found: *Found, err: anyerror) anyerror {
        if (err != error.OutOfMemory) found.refused_output = err;
        return err;
    }

    fn deinit(found: *Found, gpa: Allocator) void {
        found.output.deinit(gpa);
        found.columns.deinit(gpa);
        found.records.deinit(gpa);
    }
};

fn read(allocator: Allocator, gpa: Allocator, kind: Kind, bytes: []const u8, checksums: bool, found: *Found) Allocator.Error!void {
    found.columns.clearRetainingCapacity();
    found.records.clearRetainingCapacity();
    found.output.clearRetainingCapacity();
    found.readable = 0;
    found.refused_output = null;
    return switch (kind) {
        .parquet => readParquet(allocator, gpa, bytes, checksums, found),
        .ipc_file, .ipc_stream => readIpc(allocator, gpa, kind, bytes, found),
    };
}

fn readParquet(allocator: Allocator, gpa: Allocator, bytes: []const u8, checksums: bool, found: *Found) Allocator.Error!void {
    var reader = zparq.openBuffer(allocator, bytes, .{ .verify_checksums = checksums }) catch return;
    defer reader.deinit();
    const columns = reader.metadata.columns;
    var batch: zparq.ColumnChunk = .{};
    defer batch.deinit(allocator);
    for (0..reader.metadata.row_groups.len) |group| {
        for (columns, 0..) |column, index| {
            const verdict: Verdict = if (reader.readColumnInto(allocator, group, index, .{ .layout = .spaced }, &batch)) |_| blk: {
                var whole = named(column);
                var shape = Wyhash.init(0);
                hashChunk(&whole, &shape, &batch);
                break :blk .of(whole, shape);
            } else |err| .failed(err);
            found.readable += @intFromBool(!verdict.isError());
            try found.columns.append(gpa, verdict);
        }
        var fields: support.Fields = .{ .columns = columns };
        while (fields.next()) |field| {
            const options: zparq.RecordBatchReaderOptions = .{ .fields = &.{field.number}, .row_groups = &.{group} };
            try found.records.append(gpa, readField(allocator, &reader, field.leaves[0], options) catch |err| .failed(err));
            assemble(allocator, &reader, options, found) catch {};
        }
    }
}

fn readIpc(allocator: Allocator, gpa: Allocator, kind: Kind, bytes: []const u8, found: *Found) Allocator.Error!void {
    if (kind == .ipc_file) {
        var reader = zparq.ipc.FileReader.openBuffer(allocator, bytes, .{}) catch |err| return found.columns.append(gpa, .failed(err));
        defer reader.deinit();
        return copyIpc(allocator, gpa, &reader, found);
    }
    var source = Io.Reader.fixed(bytes);
    var reader = zparq.ipc.StreamReader.init(allocator, &source, .{}) catch |err| return found.columns.append(gpa, .failed(err));
    defer reader.deinit();
    return copyIpc(allocator, gpa, &reader, found);
}

fn copyIpc(allocator: Allocator, gpa: Allocator, reader: anytype, found: *Found) Allocator.Error!void {
    var output = Io.Writer.Allocating.fromArrayList(gpa, &found.output);
    defer found.output = output.toArrayList();
    copyBatches(allocator, gpa, reader, &output, found) catch |err| try found.columns.append(gpa, .failed(err));
}

fn copyBatches(allocator: Allocator, gpa: Allocator, reader: anytype, output: *Io.Writer.Allocating, found: *Found) !void {
    var schema = try reader.arrowSchema();
    defer if (schema.release) |release| release(&schema);
    var writer = zparq.ipc.StreamWriter.init(allocator, &output.writer, &schema, .{}) catch |err| return found.refusedByWriter(err);
    defer writer.deinit();
    while (try reader.nextArray()) |next| {
        var array = next;
        defer if (array.release) |release| release(&array);
        if (!sound(&schema, &array)) return found.refusedByWriter(error.UnsoundArray);
        writer.writeArray(&array) catch |err| return found.refusedByWriter(err);
        const hash = Wyhash.hash(0, output.written());
        try found.columns.append(gpa, .{ .whole = hash & ~Verdict.error_bit, .shape = @intCast(array.length) });
        found.readable += 1;
    }
    try writer.finish();
}

fn sound(schema: *const arrow.Schema, array: *const arrow.Array) bool {
    if (array.length < 0 or array.offset < 0 or schema.n_children != array.n_children) return false;
    const format = std.mem.span(schema.format orelse return false);
    if (std.mem.eql(u8, format, "n")) return array.n_buffers == 0 and (array.null_count == -1 or array.null_count == array.length);
    const rows: Rows = .{ .first = @intCast(array.offset), .count = @intCast(array.length), .buffers = array.buffers.?[0..@intCast(array.n_buffers)] };
    var nulls: i64 = 0;
    for (0..rows.count) |row| nulls += @intFromBool(!rows.valid(row));
    if (array.null_count != -1 and array.null_count != nulls) return false;
    for (0..@intCast(array.n_children)) |k| {
        if (!sound(schema.children.?[k], array.children.?[k])) return false;
    }
    if (schema.dictionary) |value_schema| {
        const values = array.dictionary orelse return false;
        return sound(value_schema, values) and switch (format[0]) {
            'c' => rows.within(i8, values.length),
            'C' => rows.within(u8, values.length),
            's' => rows.within(i16, values.length),
            'S' => rows.within(u16, values.length),
            'i' => rows.within(i32, values.length),
            'I' => rows.within(u32, values.length),
            'l' => rows.within(i64, values.length),
            'L' => rows.within(u64, values.length),
            else => false,
        };
    }
    const Format = enum { @"+s", @"+l", @"+m", @"+L", u, z, U, Z, vu, vz };
    return switch (std.meta.stringToEnum(Format, format) orelse return true) {
        .@"+s" => for (0..@intCast(array.n_children)) |k| {
            if (array.children.?[k].length < array.offset + array.length) break false;
        } else true,
        .@"+l", .@"+m" => rows.rising(i32, array.children.?[0].length),
        .@"+L" => rows.rising(i64, array.children.?[0].length),
        .u, .z => rows.rising(i32, null),
        .U, .Z => rows.rising(i64, null),
        .vu, .vz => rows.viewsWithin(),
    };
}

const Rows = struct {
    first: usize,
    count: usize,
    buffers: []const ?*const anyopaque,

    fn valid(rows: Rows, row: usize) bool {
        if (rows.buffers.len == 0) return true;
        return cells.bitAt(@ptrCast(rows.buffers[0] orelse return true), rows.first + row);
    }

    fn values(rows: Rows, comptime T: type) ?[*]align(1) const T {
        return @ptrCast(rows.buffers[1] orelse return null);
    }

    fn within(rows: Rows, comptime T: type, limit: i64) bool {
        const found = rows.values(T) orelse return rows.count == 0;
        for (0..rows.count) |row| {
            if (!rows.valid(row)) continue;
            const index = std.math.cast(i64, found[rows.first + row]) orelse return false;
            if (index < 0 or index >= limit) return false;
        }
        return true;
    }

    fn rising(rows: Rows, comptime T: type, limit: ?i64) bool {
        const found = rows.values(T) orelse return rows.count == 0;
        var last: i64 = 0;
        for (found[rows.first..][0 .. rows.count + 1]) |offset| {
            if (offset < last) return false;
            last = offset;
        }
        return limit == null or last <= limit.?;
    }

    fn viewsWithin(rows: Rows) bool {
        const found = rows.values(cells.View) orelse return rows.count == 0;
        const data_buffers = rows.buffers.len - 3;
        for (0..rows.count) |row| {
            if (!rows.valid(row)) continue;
            const view = found[rows.first + row];
            if (view.length < 0) return false;
            if (view.length <= cells.View.inlined) continue;
            if (view.buffer < 0 or view.buffer >= data_buffers or view.offset < 0) return false;
            const sizes: [*]align(1) const i64 = @ptrCast(rows.buffers[rows.buffers.len - 1] orelse return false);
            if (@as(i64, view.offset) + view.length > sizes[@intCast(view.buffer)]) return false;
        }
        return true;
    }
};

fn readField(allocator: Allocator, reader: *const zparq.Reader, first: zparq.metadata.Column, options: zparq.RecordBatchReaderOptions) !Verdict {
    var stream: RecordBatchReader = try .init(allocator, reader, options);
    defer stream.deinit();
    var whole = named(first);
    var shape = Wyhash.init(0);
    while (try stream.next()) |batch| {
        for (batch.columns) |view| {
            if (view.batch.max_repetition_level != 0) {
                hashChunk(&whole, &shape, view.batch);
                continue;
            }
            var rows = try view.copy(allocator);
            defer rows.deinit(allocator);
            hashChunk(&whole, &shape, &rows);
        }
    }
    return .of(whole, shape);
}

fn assemble(allocator: Allocator, reader: *const zparq.Reader, options: zparq.RecordBatchReaderOptions, found: *Found) !void {
    var stream: RecordBatchReader = try .init(allocator, reader, options);
    defer stream.deinit();
    var schema = try stream.arrowSchema();
    defer if (schema.release) |release| release(&schema);
    while (try stream.nextArray()) |assembled| {
        var array = assembled;
        defer if (array.release) |release| release(&array);
        if (!sound(&schema, &array)) found.refused_output = error.UnsoundArray;
    }
}

fn named(column: zparq.metadata.Column) Wyhash {
    var hash = Wyhash.init(0);
    for (column.path) |name| {
        hash.update(name);
        hash.update("\x00");
    }
    std.hash.autoHash(&hash, .{ column.physical_type, column.type_length, column.max_definition_level, column.max_repetition_level });
    return hash;
}

fn hashChunk(whole: *Wyhash, shape: *Wyhash, chunk: *const zparq.ColumnChunk) void {
    for ([_]*Wyhash{ whole, shape }) |hash| {
        std.hash.autoHash(hash, .{ chunk.len, chunk.value_count, chunk.null_entries, chunk.null_slots, chunk.row_count });
        if (chunk.null_slots != 0) hash.update(chunk.validity_bits.items[0 .. (chunk.value_count + 7) / 8]);
        hash.update(std.mem.sliceAsBytes(chunk.def_levels.items));
        hash.update(std.mem.sliceAsBytes(chunk.rep_levels.items));
    }
    whole.update(chunk.value_bytes.items);
    whole.update(std.mem.sliceAsBytes(chunk.offsets.items));
    whole.update(chunk.bytes.items);
}

const Change = enum { flip_bit, set_byte, zero_run, truncate, delete_run, duplicate_run };

const weights: std.EnumArray(Change, u8) = .init(.{ .flip_bit = 8, .set_byte = 8, .zero_run = 4, .truncate = 1, .delete_run = 2, .duplicate_run = 2 });

fn damage(gpa: Allocator, random: std.Random, bytes: []const u8, out: *std.ArrayList(u8), changes: *std.ArrayList(u8)) !void {
    out.clearRetainingCapacity();
    try out.appendSlice(gpa, bytes);
    const footer_length: usize = if (bytes.len >= 12 and std.mem.endsWith(u8, bytes, "PAR1")) std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little) else 0;
    const footer = bytes.len -| (footer_length +| 8);
    var low: usize = 4;
    var high = footer;
    if (footer <= 4) {
        low = 0;
        high = bytes.len;
    } else if (random.uintLessThan(u8, 5) == 0) {
        low = footer;
        high = bytes.len;
    }
    for (0..random.intRangeAtMost(usize, 1, 3)) |_| {
        const change = std.enums.values(Change)[random.weightedIndex(u8, &weights.values)];
        const at = @min(random.intRangeLessThan(usize, low, @max(high, low + 1)), out.items.len -| 1);
        if (out.items.len == 0) return;
        const run_length = @min(random.intRangeAtMost(usize, 1, 16), out.items.len - at);
        switch (change) {
            .flip_bit => out.items[at] ^= @as(u8, 1) << random.int(u3),
            .set_byte => out.items[at] = switch (random.uintLessThan(u8, 5)) {
                0 => 0x00,
                1 => 0xff,
                2 => 0x7f,
                3 => 0x80,
                else => random.int(u8),
            },
            .zero_run => @memset(out.items[at..][0..run_length], 0),
            .truncate => out.shrinkRetainingCapacity(at),
            .delete_run => out.replaceRangeAssumeCapacity(at, run_length, &.{}),
            .duplicate_run => {
                var copy: [16]u8 = undefined;
                @memcpy(copy[0..run_length], out.items[at..][0..run_length]);
                try out.insertSlice(gpa, at, copy[0..run_length]);
            },
        }
        try changes.print(gpa, " {t}@{d}", .{ change, at });
    }
}

const Keeper = struct {
    gpa: Allocator,
    io: Io,
    directory: Io.Dir,
    list: Io.File,
    at: Io.File,
    list_end: u64 = 0,
    kinds: std.AutoHashMapUnmanaged(u64, u8) = .empty,
    kept: usize = 0,

    fn init(gpa: Allocator, io: Io, path: []const u8, part: usize) !Keeper {
        var directory = try Io.Dir.cwd().openDir(io, path, .{});
        errdefer directory.close(io);
        var name: [32]u8 = undefined;
        const list = try directory.createFile(io, try std.fmt.bufPrint(&name, "cases-{d}.tsv", .{part}), .{});
        errdefer list.close(io);
        const at = try directory.createFile(io, try std.fmt.bufPrint(&name, "at-{d}", .{part}), .{});
        return .{ .gpa = gpa, .io = io, .directory = directory, .list = list, .at = at };
    }

    fn deinit(keeper: *Keeper) void {
        keeper.kinds.deinit(keeper.gpa);
        keeper.list.close(keeper.io);
        keeper.at.close(keeper.io);
        keeper.directory.close(keeper.io);
    }

    fn enter(keeper: *Keeper, case: u64) !void {
        var text: [24]u8 = undefined;
        try keeper.at.writePositionalAll(keeper.io, try std.fmt.bufPrint(&text, "{d:<20}\n", .{case}), 0);
    }

    fn offer(keeper: *Keeper, case: u64, input: *const Input, found: *const Found, reads: []const u8, bytes: []const u8, changes: []const u8) !void {
        if (keeper.kept >= most_kept) return;
        const kind = try keeper.kinds.getOrPutValue(keeper.gpa, kindOf(input, found), 0);
        if (kind.value_ptr.* == kept_per_kind) return;
        kind.value_ptr.* += 1;
        keeper.kept += 1;
        try keeper.save(case, if (input.kind == .parquet) "parquet" else "arrow", bytes);
        if (input.kind != .parquet) try keeper.save(case, "out", found.output.items);
        const line = try std.fmt.allocPrint(keeper.gpa, "{d}\t{s}\t{s}\t{s}\n", .{ case, input.path, reads, std.mem.trimStart(u8, changes, " ") });
        defer keeper.gpa.free(line);
        try keeper.list.writePositionalAll(keeper.io, line, keeper.list_end);
        keeper.list_end += line.len;
    }

    fn save(keeper: *Keeper, case: u64, extension: []const u8, bytes: []const u8) !void {
        var name: [40]u8 = undefined;
        try keeper.directory.writeFile(keeper.io, .{ .sub_path = try std.fmt.bufPrint(&name, "case-{d}.{s}", .{ case, extension }), .data = bytes });
    }

    fn kindOf(input: *const Input, found: *const Found) u64 {
        const same, const other_values, const other_shape = .{ 0, 1, 2 };
        var hash: Wyhash = .init(0);
        hash.update(input.path);
        for ([_][]const Verdict{ input.columns, input.records }, [_][]const Verdict{ found.columns.items, found.records.items }) |original, now| {
            for (now, 0..) |verdict, i| {
                const change: u64 = if (verdict.isError())
                    verdict.whole
                else if (i >= original.len or original[i].shape != verdict.shape)
                    other_shape
                else if (original[i].whole != verdict.whole) other_values else same;
                hash.update(std.mem.asBytes(&change));
            }
        }
        return hash.final();
    }
};

// --- Tests ---

test "[unit] - [damage]: the seed and the case give the same damage again, and the original stays" {
    const gpa = std.testing.allocator;
    var original: [600]u8 = undefined;
    for (&original, 0..) |*byte, i| byte.* = @truncate(i *% 31);
    std.mem.writeInt(u32, original[original.len - 8 ..][0..4], 100, .little);
    @memcpy(original[original.len - 4 ..], "PAR1");
    const before = original;
    var first: std.ArrayList(u8) = .empty;
    defer first.deinit(gpa);
    var second: std.ArrayList(u8) = .empty;
    defer second.deinit(gpa);
    var changes: std.ArrayList(u8) = .empty;
    defer changes.deinit(gpa);
    var seen: std.EnumSet(Change) = .empty;
    for (0..500) |case| {
        for ([_]*std.ArrayList(u8){ &first, &second }) |out| {
            var prng = std.Random.DefaultPrng.init(case);
            changes.clearRetainingCapacity();
            try damage(gpa, prng.random(), &original, out, &changes);
        }
        try std.testing.expectEqualSlices(u8, first.items, second.items);
        for (std.enums.values(Change)) |change| {
            if (std.mem.indexOf(u8, changes.items, @tagName(change)) != null) seen.insert(change);
        }
    }
    try std.testing.expectEqualSlices(u8, &before, &original);
    try std.testing.expect(seen.eql(.full));
}

test "[edge] - [damage]: a file of any few bytes" {
    const gpa = std.testing.allocator;
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(gpa);
    var changes: std.ArrayList(u8) = .empty;
    defer changes.deinit(gpa);
    const bytes: [13]u8 = @splat(0xff);
    for (0..bytes.len + 1) |length| {
        for (0..200) |case| {
            var prng = std.Random.DefaultPrng.init(case);
            changes.clearRetainingCapacity();
            try damage(gpa, prng.random(), bytes[0..length], &out, &changes);
        }
    }
}

test "[unit] - [differs]: a refusal is no difference, another value or another column is" {
    const one: Verdict = .{ .whole = 1 };
    const two: Verdict = .{ .whole = 2 };
    const refused: Verdict = .failed(error.CorruptPage);
    try std.testing.expect(refused.isError() and !one.isError());
    try std.testing.expect(!differs(&.{ one, two }, &.{ one, two }));
    try std.testing.expect(!differs(&.{ one, two }, &.{ refused, two }));
    try std.testing.expect(!differs(&.{ one, two }, &.{one}));
    try std.testing.expect(!differs(&.{one}, &.{ one, refused }));
    try std.testing.expect(differs(&.{ one, two }, &.{ one, one }));
    try std.testing.expect(differs(&.{ refused, two }, &.{ one, two }));
    try std.testing.expect(differs(&.{one}, &.{ one, two }));
}

test "[unit] - [sound]: an offset, an index, or a length out of range is seen" {
    const offsets = [_]i32{ 0, 2, 2, 5 };
    const indices = [_]i8{ 0, 1, 2 };
    const bits = [_]u8{0b101};
    var child_buffers = [_]?*const anyopaque{ null, &offsets };
    var child: arrow.Array = .{ .length = 5, .n_buffers = 2, .buffers = &child_buffers };
    var child_schema: arrow.Schema = .{ .format = "i" };
    var children = [_]*arrow.Array{&child};
    var child_schemas = [_]*arrow.Schema{&child_schema};
    var list_buffers = [_]?*const anyopaque{ &bits, &offsets };
    var list: arrow.Array = .{ .length = 3, .null_count = 1, .n_buffers = 2, .buffers = &list_buffers, .n_children = 1, .children = &children };
    const list_schema: arrow.Schema = .{ .format = "+l", .n_children = 1, .children = &child_schemas };
    try std.testing.expect(sound(&list_schema, &list));
    child.length = 4;
    try std.testing.expect(!sound(&list_schema, &list));
    child.length = 5;
    list.null_count = 0;
    try std.testing.expect(!sound(&list_schema, &list));

    var index_buffers = [_]?*const anyopaque{ null, &indices };
    var keyed: arrow.Array = .{ .length = 3, .n_buffers = 2, .buffers = &index_buffers, .dictionary = &child };
    const keyed_schema: arrow.Schema = .{ .format = "c", .dictionary = &child_schema };
    child.length = 3;
    try std.testing.expect(sound(&keyed_schema, &keyed));
    child.length = 2;
    try std.testing.expect(!sound(&keyed_schema, &keyed));
    index_buffers[0] = &bits;
    keyed.null_count = 1;
    child.length = 3;
    try std.testing.expect(sound(&keyed_schema, &keyed));
}
