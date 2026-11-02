//! In-process validation of the zarrow module on whole files.
//!
//!   validate leaks [--max-failures N] FILE...
//!     Reads every column of every row group through each public read path
//!     (whole columns in both layouts, the column and row cursors, record
//!     export) from a buffer and from a file, and requires no leaked bytes.
//!     Then fails each allocation in turn, up to N failure points per file
//!     (spread evenly when there are more), and requires every run to end in
//!     an error or a result, with no leak and no crash.
//!
//!   validate corrupt [--max-offsets N] FILE...
//!     Flips each byte of the page region in turn (up to N offsets per file,
//!     spread evenly), with checksums verified and with them ignored under
//!     small page and decode limits, and reads every column: each read must
//!     end in a value or an error, with no leak and no crash.
//!
//!   validate sources FILE...
//!     Requires buffer input and positional file input to give identical
//!     batches for every column and layout.
//!
//! One line per file goes to stdout: "pass" or "FAIL", then the file and the
//! counts. The exit status is 1 when any file fails, 2 on a usage error.
//! Errors a column returns (an unsupported encoding, a corrupt page) are part of
//! the read, not failures: the check is about memory, not coverage.

const std = @import("std");
const zarrow = @import("zarrow");

const Io = std.Io;
const Allocator = std.mem.Allocator;

pub fn main(init: std.process.Init) !u8 {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len < 3) return usage();
    const io = init.io;
    var max_failures: usize = 2000;
    var first: usize = 2;
    if (std.mem.eql(u8, args[2], "--max-failures") or std.mem.eql(u8, args[2], "--max-offsets")) {
        if (args.len < 5) return usage();
        max_failures = std.fmt.parseInt(usize, args[3], 10) catch return usage();
        first = 4;
    }
    var out_buffer: [4096]u8 = undefined;
    var out = Io.File.stdout().writerStreaming(io, &out_buffer);
    const w = &out.interface;
    var failed = false;
    for (args[first..]) |path| {
        const bytes = Io.Dir.cwd().readFileAlloc(io, path, init.gpa, .unlimited) catch |err| {
            try w.print("FAIL\t{s}\tcannot read: {t}\n", .{ path, err });
            failed = true;
            continue;
        };
        defer init.gpa.free(bytes);
        const ok = if (std.mem.eql(u8, args[1], "leaks"))
            try leaks(w, io, path, bytes, max_failures)
        else if (std.mem.eql(u8, args[1], "corrupt"))
            try corrupt(w, init.gpa, path, bytes, max_failures)
        else if (std.mem.eql(u8, args[1], "sources"))
            try sources(w, init.gpa, io, path, bytes)
        else
            return usage();
        if (!ok) failed = true;
        try w.flush();
    }
    try w.flush();
    return if (failed) 1 else 0;
}

fn usage() u8 {
    std.debug.print("usage: validate leaks [--max-failures N] FILE... | validate corrupt [--max-offsets N] FILE... | validate sources FILE...\n", .{});
    return 2;
}

const Input = struct { bytes: []const u8, io: Io, path: []const u8 };

/// Every public read path over one input. Column errors are expected and
/// skipped; only allocation failures propagate, so a run under a failing
/// allocator stops at the induced failure.
fn readEverything(allocator: Allocator, input: Input, from_file: bool) !void {
    var file: ?Io.File = null;
    defer if (file) |f| f.close(input.io);
    var reader = if (from_file) blk: {
        file = Io.Dir.cwd().openFile(input.io, input.path, .{}) catch return;
        break :blk zarrow.openFile(allocator, input.io, file.?, .{}) catch |err| return passOom(err);
    } else zarrow.openBuffer(allocator, input.bytes, .{}) catch |err| return passOom(err);
    defer reader.deinit();

    var batch: zarrow.Batch = .{};
    defer batch.deinit(allocator);
    for (reader.metadata.row_groups, 0..) |_, group| {
        for (reader.metadata.columns, 0..) |_, column| {
            inline for (.{ zarrow.Layout.dense, zarrow.Layout.spaced }) |layout| {
                reader.readColumnInto(allocator, group, column, .{ .layout = layout }, &batch) catch |err| try passOom(err);
            }
            if (zarrow.ColumnCursor.init(&reader, group, column, .{})) |cursor_value| {
                var cursor = cursor_value;
                defer cursor.deinit();
                while (cursor.next() catch |err| blk: {
                    try passOom(err);
                    break :blk null;
                }) |_| {}
            } else |err| try passOom(err);
            if (zarrow.RowCursor.init(&reader, group, column, .{})) |cursor_value| {
                var cursor = cursor_value;
                defer cursor.deinit();
                while (cursor.next() catch |err| blk: {
                    try passOom(err);
                    break :blk null;
                }) |_| {}
            } else |err| try passOom(err);
        }
        if (zarrow.readRowGroup(allocator, &reader, group)) |record_value| {
            var record = record_value;
            record.deinit();
        } else |err| try passOom(err);
    }
}

fn passOom(err: anyerror) error{OutOfMemory}!void {
    if (err == error.OutOfMemory) return error.OutOfMemory;
}

fn leaks(w: *Io.Writer, io: Io, path: []const u8, bytes: []const u8, max_failures: usize) !bool {
    const input: Input = .{ .bytes = bytes, .io = io, .path = path };
    var allocations: usize = 0;
    for ([_]bool{ false, true }) |from_file| {
        var debug: std.heap.DebugAllocator(.{}) = .init;
        var counting = std.testing.FailingAllocator.init(debug.allocator(), .{});
        readEverything(counting.allocator(), input, from_file) catch |err| {
            _ = debug.deinit();
            try w.print("FAIL\t{s}\tunexpected {t} without an induced failure\n", .{ path, err });
            return false;
        };
        if (debug.deinit() == .leak) {
            try w.print("FAIL\t{s}\tleak reading from {s}\n", .{ path, if (from_file) "file" else "buffer" });
            return false;
        }
        allocations = @max(allocations, counting.allocations);
    }
    const points = @min(allocations, max_failures);
    var tried: usize = 0;
    var index: usize = 0;
    while (index < allocations and tried < points) : (tried += 1) {
        for ([_]bool{ false, true }) |from_file| {
            var debug: std.heap.DebugAllocator(.{}) = .init;
            var failing = std.testing.FailingAllocator.init(debug.allocator(), .{ .fail_index = index });
            readEverything(failing.allocator(), input, from_file) catch {};
            if (debug.deinit() == .leak) {
                try w.print("FAIL\t{s}\tleak after failing allocation {d} reading from {s}\n", .{ path, index, if (from_file) "file" else "buffer" });
                return false;
            }
        }
        index += @max(1, allocations / points);
    }
    try w.print("pass\t{s}\tallocations={d} failure_points={d}\n", .{ path, allocations, tried });
    return true;
}

fn corrupt(w: *Io.Writer, gpa: Allocator, path: []const u8, bytes: []const u8, max_offsets: usize) !bool {
    if (bytes.len < 12) {
        try w.print("pass\t{s}\ttoo short to have pages\n", .{path});
        return true;
    }
    const footer_length = std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little);
    const data_end = if (footer_length + 8 > bytes.len - 4) 4 else bytes.len - 8 - footer_length;
    const span = data_end - 4;
    const offsets = @min(span, max_offsets);
    const copy = try gpa.dupe(u8, bytes);
    defer gpa.free(copy);
    const option_sets = [_]zarrow.Options{
        .{},
        .{ .verify_checksums = false, .max_decode_bytes = 1024 * 1024, .max_page_bytes = 1024 * 1024 },
    };
    var decoded: usize = 0;
    for (0..offsets) |i| {
        const offset = 4 + (if (offsets == span) i else i * span / offsets);
        copy[offset] ^= 0xff;
        defer copy[offset] ^= 0xff;
        for (option_sets) |options| {
            var debug: std.heap.DebugAllocator(.{}) = .init;
            const allocator = debug.allocator();
            if (zarrow.openBuffer(allocator, copy, options)) |opened| {
                var reader = opened;
                var batch: zarrow.Batch = .{};
                for (reader.metadata.row_groups, 0..) |_, group| {
                    for (reader.metadata.columns, 0..) |_, column| {
                        if (reader.readColumnInto(allocator, group, column, .{}, &batch)) |_| decoded += 1 else |_| {}
                    }
                }
                batch.deinit(allocator);
                reader.deinit();
            } else |_| {}
            if (debug.deinit() == .leak) {
                try w.print("FAIL\t{s}\tleak after flipping byte {d}\n", .{ path, offset });
                return false;
            }
        }
    }
    try w.print("pass\t{s}\toffsets={d} decoded_columns={d}\n", .{ path, offsets, decoded });
    return true;
}

fn sources(w: *Io.Writer, gpa: Allocator, io: Io, path: []const u8, bytes: []const u8) !bool {
    var from_buffer = zarrow.openBuffer(gpa, bytes, .{}) catch |err| {
        try w.print("pass\t{s}\trejected by both? buffer: {t}\n", .{ path, err });
        return true;
    };
    defer from_buffer.deinit();
    const file = try Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    var from_file = zarrow.openFile(gpa, io, file, .{}) catch |err| {
        try w.print("FAIL\t{s}\tbuffer opens, file fails: {t}\n", .{ path, err });
        return false;
    };
    defer from_file.deinit();
    var a: zarrow.Batch = .{};
    defer a.deinit(gpa);
    var b: zarrow.Batch = .{};
    defer b.deinit(gpa);
    var compared: usize = 0;
    for (from_buffer.metadata.row_groups, 0..) |_, group| {
        for (from_buffer.metadata.columns, 0..) |_, column| {
            inline for (.{ zarrow.Layout.dense, zarrow.Layout.spaced }) |layout| {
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
    try w.print("pass\t{s}\tbatches={d}\n", .{ path, compared });
    return true;
}

fn sameBatch(a: *const zarrow.Batch, b: *const zarrow.Batch) bool {
    if (a.physical_type != b.physical_type or a.len != b.len or a.null_count != b.null_count) return false;
    if (a.valueCount() != b.valueCount()) return false;
    if (!std.mem.eql(u8, std.mem.sliceAsBytes(a.definitionLevels() orelse &.{}), std.mem.sliceAsBytes(b.definitionLevels() orelse &.{}))) return false;
    if (!std.mem.eql(u8, std.mem.sliceAsBytes(a.repetitionLevels() orelse &.{}), std.mem.sliceAsBytes(b.repetitionLevels() orelse &.{}))) return false;
    for (0..a.valueCount()) |i| {
        if (a.isNull(i) != b.isNull(i)) return false;
        if (a.isNull(i)) continue;
        if (!sameValue(a, b, i)) return false;
    }
    return true;
}

fn sameValue(a: *const zarrow.Batch, b: *const zarrow.Batch, i: usize) bool {
    return switch (a.physical_type) {
        .boolean => a.boolean(i) == b.boolean(i),
        .byte_array, .fixed_len_byte_array => std.mem.eql(u8, a.byteArray(i), b.byteArray(i)),
        .int32 => eqlAt(i32, a, b, i),
        .int64 => eqlAt(i64, a, b, i),
        .float => eqlAt(f32, a, b, i),
        .double => eqlAt(f64, a, b, i),
        .int96 => eqlAt([12]u8, a, b, i),
        _ => false,
    };
}

fn eqlAt(comptime T: type, a: *const zarrow.Batch, b: *const zarrow.Batch, i: usize) bool {
    const va = a.values(T) catch return false;
    const vb = b.values(T) catch return false;
    return std.mem.eql(u8, std.mem.asBytes(&va[i]), std.mem.asBytes(&vb[i]));
}
