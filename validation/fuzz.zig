//! Fuzzing in process: damages a file, reads it, and compares what it reads with the
//! undamaged file, thousands of times a second.
//!
//!   validate fuzz --seed N --seconds S [--part K/N] [--keep DIR] [--case I] FILE...
//!
//! A case changes one to three places of one file: a bit, a byte, a run of bytes, or the
//! file's end. One in five aims at the footer, and every second case is read without
//! checking page checksums, so that damage gets past them. The case's number and the seed
//! give the same damage again (`--case`). Every column is read whole, each top-level field is
//! streamed as records, and its Arrow arrays are assembled. The case fails when a read
//! leaks, frees what it does not hold, takes more memory than `most_bytes`, lasts longer
//! than `most_seconds`, or hands out arrays that are not valid; a crash or a hang ends the
//! program, and the file `at-K` in DIR names the case.
//!
//! An Arrow IPC file or stream is damaged alike. What is read of it is written as a stream
//! again, which is compared and kept in place of the columns.
//!
//! A refusal is a right answer to damage, and so is a column that reads as in the undamaged
//! file. A column that reads otherwise may be right too, since a page without a checksum
//! can hold other values. DIR gets such a case, unless its checksums were not checked, for
//! the other readers to judge (checks/oracles.py judge): a few of
//! each kind, a kind being a file and what became of each of its columns: refused with what
//! error, the same, other values, or another list structure. `cases-K.tsv`
//! lists them: the case, the undamaged file, which reads changed, and the damage.

const std = @import("std");
const zparq = @import("zparq");

const Ledger = @import("ledger.zig").Ledger;
const arrow = zparq.arrow;

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Wyhash = std.hash.Wyhash;

/// Cases kept of one kind, and of all.
const kept_per_kind = 2;
const kept_most = 150;
/// The most that reading a damaged fixture may hold: its limits allow a page and a decode
/// budget of 64 MiB each, and 4 MiB per column beside them.
const most_bytes = 512 * 1024 * 1024;
const most_seconds = 5;

pub const Options = struct {
    seed: u64 = 1,
    seconds: u64 = 10,
    part: u64 = 0,
    parts: u64 = 1,
    keep: ?[]const u8 = null,
    case: ?u64 = null,
};

/// What one read made of a column: its error, or the hash of everything it holds.
const Verdict = struct {
    whole: u64,
    /// The hash of its levels, nulls, and counts alone.
    shape: u64 = 0,

    // A hash gives up its top bit, which marks an error.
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
    /// The verdicts of the undamaged file: whole columns, then records, group by group.
    columns: []const Verdict,
    records: []const Verdict,
};

pub fn run(gpa: Allocator, io: Io, w: *Io.Writer, options: Options, paths: []const []const u8) !u8 {
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var ledger: Ledger = .{};
    defer ledger.deinit();

    const inputs = try arena.alloc(Input, paths.len);
    for (inputs, paths) |*input, path| {
        const bytes = try Io.Dir.cwd().readFileAlloc(io, path, arena, .unlimited);
        var found: Found = .{};
        const kind: Kind = .of(bytes);
        read(ledger.allocator(), gpa, kind, bytes, true, &found) catch return error.OutOfMemory;
        defer found.deinit(gpa);
        if (!ledger.settle()) return error.UndamagedFileLeaks;
        input.* = .{ .path = path, .kind = kind, .bytes = bytes, .columns = try arena.dupe(Verdict, found.columns.items), .records = try arena.dupe(Verdict, found.records.items) };
    }

    var keeper: ?Keeper = if (options.keep) |directory| try Keeper.init(io, directory, options.part) else null;
    defer if (keeper) |*open| open.deinit(gpa, io);
    var damaged: std.ArrayList(u8) = .empty;
    defer damaged.deinit(gpa);
    var changes: std.ArrayList(u8) = .empty;
    defer changes.deinit(gpa);
    var found: Found = .{};
    defer found.deinit(gpa);

    var totals: struct { cases: u64 = 0, refused: u64 = 0, same: u64 = 0, changed: u64 = 0, failed: u64 = 0 } = .{};
    const start = seconds();
    var case = options.case orelse options.part;
    while (true) : (case += options.parts) {
        const before = seconds();
        if (options.case == null and before - start >= @as(f64, @floatFromInt(options.seconds))) break;
        var prng = std.Random.DefaultPrng.init(Wyhash.hash(options.seed, std.mem.asBytes(&std.mem.nativeToLittle(u64, case))));
        const random = prng.random();
        const input = &inputs[random.uintLessThan(usize, inputs.len)];
        changes.clearRetainingCapacity();
        try damage(gpa, random, input.bytes, &damaged, &changes);
        if (keeper) |*open| try open.enter(io, case);

        ledger.peak = 0;
        const checked = random.boolean();
        read(ledger.allocator(), gpa, input.kind, damaged.items, checked, &found) catch return error.OutOfMemory;
        totals.cases += 1;
        const peak = ledger.peak;
        const failure: ?[]const u8 = if (!ledger.settle())
            "a leak or a wrong free"
        else if (peak > most_bytes)
            "more memory than the limits allow"
        else if (seconds() - before > most_seconds)
            "a read that takes too long"
        else if (found.refused_output) |err|
            @errorName(err)
        else
            null;
        if (failure) |reason| {
            totals.failed += 1;
            try w.print("FAIL\tcase {d}\t{s} ({d} MiB)\t{s}{s}\n", .{ case, reason, peak >> 20, input.path, changes.items });
        }
        const columns = differs(input.columns, found.columns.items);
        const records = differs(input.records, found.records.items);
        if (columns or records) {
            totals.changed += 1;
            if (keeper) |*open| if (checked) try open.offer(gpa, io, case, input, &found, columns, records, damaged.items, changes.items);
        } else if (found.readable == 0) totals.refused += 1 else totals.same += 1;
        if (options.case != null) break;
    }
    try w.print("cases={d} failures={d} refused={d} same={d} changed={d} kept={d}\n", .{ totals.cases, totals.failed, totals.refused, totals.same, totals.changed, if (keeper) |open| open.kept else 0 });
    try w.flush();
    if (totals.cases == 0) return 3;
    return if (totals.failed > 0) 1 else 0;
}

fn seconds() f64 {
    var now: std.os.linux.timespec = undefined;
    _ = std.os.linux.clock_gettime(.MONOTONIC, &now);
    return @as(f64, @floatFromInt(now.sec)) + @as(f64, @floatFromInt(now.nsec)) / 1e9;
}

/// Whether a column that was read holds something else than in the undamaged file. A
/// refusal differs from nothing.
fn differs(original: []const Verdict, now: []const Verdict) bool {
    for (now, 0..) |verdict, i| {
        if (verdict.isError()) continue;
        if (i >= original.len or original[i].whole != verdict.whole) return true;
    }
    return false;
}

/// The verdicts of one read, with their memory kept from case to case.
const Found = struct {
    columns: std.ArrayList(Verdict) = .empty,
    records: std.ArrayList(Verdict) = .empty,
    readable: usize = 0,
    /// Why a schema or an array that a read handed out is no valid one, if it is not:
    /// `sound` finds a fault in it, or the writer refuses it.
    refused_output: ?anyerror = null,
    /// What was read of an IPC file, written as a stream.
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

/// Reads everything `bytes` holds, as the kind of file it comes from. `allocator` is
/// zparq's, `gpa` the verdicts'.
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

/// Reads every column of a Parquet file whole, and every field as records.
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
        var first: usize = 0;
        var field: usize = 0;
        while (first < columns.len) : (field += 1) {
            const end = fieldEnd(columns, first);
            try found.records.append(gpa, readField(allocator, &reader, group, field, columns[first..end]) catch |err| Verdict.failed(err));
            assemble(allocator, &reader, group, field, found) catch {};
            first = end;
        }
    }
}

/// Reads an Arrow IPC file or stream and writes what it holds as a stream again. Each batch
/// is one verdict, the hash of everything written up to its end, so damage shows in the
/// first batch it reaches. `found.output` keeps the stream for the other readers.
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

/// Whether every offset, index, and view of an array stays within what it points into, its
/// lengths fit its children, and its null count is that of its bitmap. The C interface gives
/// no buffer sizes, so the end of a byte array's offsets is not checked here.
fn sound(schema: *const arrow.Schema, array: *const arrow.Array) bool {
    if (array.length < 0 or array.offset < 0 or schema.n_children != array.n_children) return false;
    const format = std.mem.span(schema.format orelse return false);
    // A null array has no bitmap, and no row of it has a value.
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
            inline 'c', 'C', 's', 'S', 'i', 'I', 'l', 'L' => |code| rows.within(IndexOf(code), values.length),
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

fn IndexOf(comptime code: u8) type {
    return switch (code) {
        'c' => i8,
        'C' => u8,
        's' => i16,
        'S' => u16,
        'i' => i32,
        'I' => u32,
        'l' => i64,
        'L' => u64,
        else => unreachable,
    };
}

/// The rows of one array: what `sound` reads of its buffers.
const Rows = struct {
    first: usize,
    count: usize,
    buffers: []const ?*const anyopaque,

    fn valid(rows: Rows, row: usize) bool {
        if (rows.buffers.len == 0) return true;
        const bits: [*]const u8 = @ptrCast(rows.buffers[0] orelse return true);
        const at = rows.first + row;
        return bits[at / 8] >> @intCast(at % 8) & 1 != 0;
    }

    fn values(rows: Rows, comptime T: type) ?[*]align(1) const T {
        return @ptrCast(rows.buffers[1] orelse return null);
    }

    /// Whether the index of each present row is at least zero and below `limit`.
    fn within(rows: Rows, comptime T: type, limit: i64) bool {
        const found = rows.values(T) orelse return rows.count == 0;
        for (0..rows.count) |row| {
            if (!rows.valid(row)) continue;
            const index = std.math.cast(i64, found[rows.first + row]) orelse return false;
            if (index < 0 or index >= limit) return false;
        }
        return true;
    }

    /// Whether the offsets start at zero or above, never fall, and end by `limit`.
    fn rising(rows: Rows, comptime T: type, limit: ?i64) bool {
        const found = rows.values(T) orelse return rows.count == 0;
        var last: i64 = 0;
        for (found[rows.first..][0 .. rows.count + 1]) |offset| {
            if (offset < last) return false;
            last = offset;
        }
        return limit == null or last <= limit.?;
    }

    /// Whether each present view of over twelve bytes lies in its data buffer. The sizes of
    /// the data buffers are the array's last buffer.
    fn viewsWithin(rows: Rows) bool {
        const View = extern struct { length: i32, prefix: u32, buffer: i32, offset: i32 };
        const found = rows.values(View) orelse return rows.count == 0;
        const data_buffers = rows.buffers.len - 3;
        for (0..rows.count) |row| {
            if (!rows.valid(row)) continue;
            const view = found[rows.first + row];
            if (view.length < 0) return false;
            if (view.length <= 12) continue;
            if (view.buffer < 0 or view.buffer >= data_buffers or view.offset < 0) return false;
            const sizes: [*]align(1) const i64 = @ptrCast(rows.buffers[rows.buffers.len - 1] orelse return false);
            if (@as(i64, view.offset) + view.length > sizes[@intCast(view.buffer)]) return false;
        }
        return true;
    }
};

/// The index after the last leaf of the top-level field whose first leaf is `first`.
fn fieldEnd(columns: []const zparq.metadata.Column, first: usize) usize {
    var end = first + 1;
    while (end < columns.len and std.mem.eql(u8, columns[end].path[0], columns[first].path[0]) and columns[end].path.len > 1) end += 1;
    return end;
}

fn readField(allocator: Allocator, reader: *const zparq.Reader, group: usize, field: usize, leaves: []const zparq.metadata.Column) !Verdict {
    var stream = try zparq.RecordBatchReader.init(allocator, reader, .{ .fields = &.{field}, .row_groups = &.{group} });
    defer stream.deinit();
    var whole = named(leaves[0]);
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

/// Assembles the Arrow arrays of one field, each of which must be `sound`.
fn assemble(allocator: Allocator, reader: *const zparq.Reader, group: usize, field: usize, found: *Found) !void {
    var stream = try zparq.RecordBatchReader.init(allocator, reader, .{ .fields = &.{field}, .row_groups = &.{group} });
    defer stream.deinit();
    var schema = try stream.arrowSchema();
    defer if (schema.release) |release| release(&schema);
    while (try stream.nextArray()) |assembled| {
        var array = assembled;
        defer if (array.release) |release| release(&array);
        if (!sound(&schema, &array)) found.refused_output = error.UnsoundArray;
    }
}

/// A hash that holds what a column is: its path, its types, and its levels.
fn named(column: zparq.metadata.Column) Wyhash {
    var hash = Wyhash.init(0);
    for (column.path) |name| {
        hash.update(name);
        hash.update("\x00");
    }
    std.hash.autoHash(&hash, .{ column.physical_type, column.type_length, column.max_definition_level, column.max_repetition_level });
    return hash;
}

/// Adds everything `chunk` holds to `whole`, and its levels, nulls, and counts to `shape`.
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
/// How often each change comes. One that moves or cuts what follows it leaves the footer's
/// offsets wrong, and the file is then refused early.
const weights = [_]u8{ 8, 8, 4, 1, 2, 2 };

/// Writes a damaged copy of `bytes` to `out` and what was done to `changes`.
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
        const change = std.enums.values(Change)[random.weightedIndex(u8, &weights)];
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

/// Keeps the cases that the other readers judge, and names the case being read.
const Keeper = struct {
    directory: Io.Dir,
    list: Io.File,
    at: Io.File,
    list_end: u64 = 0,
    kinds: std.AutoHashMapUnmanaged(u64, u8) = .empty,
    kept: usize = 0,

    fn init(io: Io, path: []const u8, part: u64) !Keeper {
        var directory = try Io.Dir.cwd().openDir(io, path, .{});
        errdefer directory.close(io);
        var name: [32]u8 = undefined;
        const list = try directory.createFile(io, try std.fmt.bufPrint(&name, "cases-{d}.tsv", .{part}), .{});
        errdefer list.close(io);
        return .{ .directory = directory, .list = list, .at = try directory.createFile(io, try std.fmt.bufPrint(&name, "at-{d}", .{part}), .{}) };
    }

    fn deinit(keeper: *Keeper, gpa: Allocator, io: Io) void {
        keeper.kinds.deinit(gpa);
        keeper.list.close(io);
        keeper.at.close(io);
        keeper.directory.close(io);
    }

    fn enter(keeper: *Keeper, io: Io, case: u64) !void {
        var text: [24]u8 = undefined;
        try keeper.at.writePositionalAll(io, try std.fmt.bufPrint(&text, "{d:<20}\n", .{case}), 0);
    }

    fn offer(keeper: *Keeper, gpa: Allocator, io: Io, case: u64, input: *const Input, found: *const Found, columns: bool, records: bool, bytes: []const u8, changes: []const u8) !void {
        if (keeper.kept >= kept_most) return;
        // The kind: the file, and for each column its error, or whether its values, or its
        // levels too, changed.
        var hash = Wyhash.init(0);
        hash.update(input.path);
        for ([_][2][]const Verdict{ .{ input.columns, found.columns.items }, .{ input.records, found.records.items } }) |pair| {
            for (pair[1], 0..) |verdict, i| {
                const seen: u64 = if (verdict.isError()) verdict.whole else if (i >= pair[0].len or pair[0][i].shape != verdict.shape) 2 else @intFromBool(pair[0][i].whole != verdict.whole);
                hash.update(std.mem.asBytes(&seen));
            }
        }
        const kind = try keeper.kinds.getOrPutValue(gpa, hash.final(), 0);
        if (kind.value_ptr.* == kept_per_kind) return;
        kind.value_ptr.* += 1;
        keeper.kept += 1;
        var name: [40]u8 = undefined;
        try keeper.directory.writeFile(io, .{ .sub_path = try std.fmt.bufPrint(&name, "case-{d}.{s}", .{ case, if (input.kind == .parquet) "parquet" else "arrow" }), .data = bytes });
        if (input.kind != .parquet) try keeper.directory.writeFile(io, .{ .sub_path = try std.fmt.bufPrint(&name, "case-{d}.out", .{case}), .data = found.output.items });
        var line: std.ArrayList(u8) = .empty;
        defer line.deinit(gpa);
        try line.print(gpa, "{d}\t{s}\t{s}\t{s}\n", .{ case, input.path, if (columns and records) "both" else if (columns) "columns" else "records", std.mem.trimStart(u8, changes, " ") });
        try keeper.list.writePositionalAll(io, line.items, keeper.list_end);
        keeper.list_end += line.items.len;
    }
};

test "[unit] - damage: the seed and the case give the same damage again, and the original stays" {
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

test "[edge] - damage: a file of any few bytes" {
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

test "[unit] - differs: a refusal is no difference, another value or another column is" {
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

test "[unit] - sound: an offset, an index, or a length out of range is seen" {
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
