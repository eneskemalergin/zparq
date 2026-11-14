//! Streams selected top-level fields through a filtered RecordBatchReader and
//! prints the rows it returns, for the pruning check (checks/prune_check.py).
//!
//!   zparq-prune [--count] [--fields LIST] [--filter SPEC]... FILE
//!
//! SPEC is `FIELD OP ARG...` with FIELD a top-level field index and OP one of
//! eq, lt, le, gt, ge (one argument), between (two, inclusive), isnull, notnull.
//! An argument is read as the leaf's physical type: integers in decimal,
//! floats in decimal (a float column rounds it to its width), and bytes as hex
//! behind an `x`. LIST is comma-separated field indices; the default is every
//! top-level leaf of an integer, float, or byte-array type.
//!
//! The output is `fields LIST`, then one line per returned row with its values
//! tab-separated: `-` for a null, a decimal integer, `f` or `d` then the bits
//! of a float or double in hex, or `x` then the bytes of a byte array in hex.
//! With --count, prints `rows N batches M` instead. A refused stream prints
//! `refused ERROR`.

const std = @import("std");
const zparq = @import("zparq");

const predicate = zparq.predicate;

/// The physical type of a leaf and whether its integer annotation is unsigned.
const Kind = struct { physical: zparq.metadata.PhysicalType, unsigned: bool };

/// Whether the annotation of a schema node makes its integers unsigned.
fn unsignedAnnotation(node: zparq.metadata.SchemaNode) bool {
    if (node.logical_type) |logical| return switch (logical) {
        .integer => |integer| !integer.signed,
        else => false,
    };
    const converted = node.converted_type orelse return false;
    return switch (converted) {
        .uint_8, .uint_16, .uint_32, .uint_64 => true,
        else => false,
    };
}

/// The top-level fields of a file: each one's column kind when it is a leaf, and
/// the leaf's column index.
const Field = struct { kind: ?Kind, column: ?usize };

pub fn run(init: std.process.Init, args: []const []const u8) !void {
    const gpa = init.gpa;
    const io = init.io;
    const arena = init.arena.allocator();
    var count_only = false;
    var fields_arg: ?[]const u8 = null;
    var specs: std.ArrayList([]const u8) = .empty;
    var path: ?[]const u8 = null;
    var index: usize = 1;
    while (index < args.len) : (index += 1) {
        if (std.mem.eql(u8, args[index], "--count")) {
            count_only = true;
        } else if (std.mem.eql(u8, args[index], "--fields")) {
            index += 1;
            if (index >= args.len) return error.Usage;
            fields_arg = args[index];
        } else if (std.mem.eql(u8, args[index], "--filter")) {
            index += 1;
            if (index >= args.len) return error.Usage;
            try specs.append(arena, args[index]);
        } else {
            path = args[index];
        }
    }
    const file_path = path orelse return error.Usage;
    const file = try std.Io.Dir.cwd().openFile(io, file_path, .{});
    defer file.close(io);
    var reader = try zparq.openFile(gpa, io, file, .{});
    defer reader.deinit();

    const fields = try topLevelFields(arena, &reader);
    var selected: std.ArrayList(usize) = .empty;
    if (fields_arg) |list| {
        var parts = std.mem.splitScalar(u8, list, ',');
        while (parts.next()) |part| try selected.append(arena, try std.fmt.parseInt(usize, part, 10));
    } else for (fields, 0..) |field, i| {
        const kind = field.kind orelse continue;
        if (kind.physical == .int32 or kind.physical == .int64 or kind.physical == .float or kind.physical == .double or kind.physical == .byte_array) try selected.append(arena, i);
    }
    for (selected.items) |field| {
        if (field >= fields.len or fields[field].kind == null) return error.Usage;
    }
    var terms: std.ArrayList(predicate.Term) = .empty;
    for (specs.items) |spec| try terms.append(arena, try parseTerm(arena, fields, spec));

    var buffer: [4096]u8 = undefined;
    var output = std.Io.File.stdout().writerStreaming(io, &buffer);
    const writer = &output.interface;
    var stream = zparq.RecordBatchReader.init(gpa, &reader, .{ .fields = selected.items, .filter = terms.items }) catch |err| {
        try writer.print("refused {s}\n", .{@errorName(err)});
        return writer.flush();
    };
    defer stream.deinit();
    var rows: usize = 0;
    var batches: usize = 0;
    if (!count_only) {
        try writer.writeAll("fields");
        for (selected.items, 0..) |field, i| try writer.print("{s}{d}", .{ if (i == 0) " " else ",", field });
        try writer.writeAll("\n");
    }
    while (true) {
        const batch = stream.next() catch |err| {
            try writer.print("refused {s}\n", .{@errorName(err)});
            break;
        } orelse break;
        batches += 1;
        rows += batch.rows;
        if (count_only) continue;
        for (0..batch.rows) |row| {
            for (batch.columns, 0..) |view, column| {
                if (column > 0) try writer.writeByte('\t');
                try writeValue(writer, view, row, fields[selected.items[column]].kind.?);
            }
            try writer.writeByte('\n');
        }
    }
    if (count_only) {
        try writer.print("rows {d} batches {d} read {d}\n", .{ rows, batches, try readBytes(init) });
    }
    try writer.flush();
}

/// The bytes this process has read from storage so far (the `rchar` of
/// /proc/self/io, which counts every read and pread).
fn readBytes(init: std.process.Init) !u64 {
    // A /proc file reports size 0, so it is read at a fixed size rather than to its end.
    const file = try std.Io.Dir.cwd().openFile(init.io, "/proc/self/io", .{});
    defer file.close(init.io);
    var buffer: [1024]u8 = undefined;
    const text = buffer[0..try file.readPositionalAll(init.io, &buffer, 0)];
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |line| {
        if (!std.mem.startsWith(u8, line, "rchar: ")) continue;
        return std.fmt.parseInt(u64, line["rchar: ".len..], 10);
    }
    return error.InvalidMetadata;
}

/// The top-level fields in order. A leaf has its kind and column; a group has neither.
fn topLevelFields(arena: std.mem.Allocator, reader: *const zparq.Reader) ![]Field {
    const schema = reader.metadata.schema;
    const fields = try arena.alloc(Field, schema[0].num_children);
    var node: usize = 1;
    for (fields) |*field| {
        if (schema[node].isGroup()) {
            field.* = .{ .kind = null, .column = null };
        } else {
            const column = for (reader.metadata.columns, 0..) |leaf, c| {
                if (leaf.node == node) break c;
            } else return error.InvalidMetadata;
            const leaf = reader.metadata.columns[column];
            field.* = .{ .kind = .{ .physical = leaf.physical_type, .unsigned = unsignedAnnotation(schema[node]) }, .column = column };
        }
        node = skipSubtree(schema, node);
    }
    return fields;
}

fn skipSubtree(schema: []const zparq.metadata.SchemaNode, index: usize) usize {
    if (!schema[index].isGroup()) return index + 1;
    var next = index + 1;
    for (0..schema[index].num_children) |_| next = skipSubtree(schema, next);
    return next;
}

/// Parses `FIELD OP ARG...` into a term, reading each argument as the field's type.
fn parseTerm(arena: std.mem.Allocator, fields: []const Field, spec: []const u8) !predicate.Term {
    var tokens = std.mem.tokenizeScalar(u8, spec, ' ');
    const field = try std.fmt.parseInt(usize, tokens.next() orelse return error.Usage, 10);
    if (field >= fields.len) return error.Usage;
    const kind = fields[field].kind orelse return error.Usage;
    const op = tokens.next() orelse return error.Usage;
    const op_value: predicate.Op = if (std.mem.eql(u8, op, "isnull"))
        .is_null
    else if (std.mem.eql(u8, op, "notnull"))
        .is_not_null
    else if (std.mem.eql(u8, op, "between")) .{ .between = .{
        .lo = try literal(arena, kind, tokens.next() orelse return error.Usage),
        .hi = try literal(arena, kind, tokens.next() orelse return error.Usage),
    } } else blk: {
        const value = try literal(arena, kind, tokens.next() orelse return error.Usage);
        if (std.mem.eql(u8, op, "eq")) break :blk .{ .eq = value };
        if (std.mem.eql(u8, op, "lt")) break :blk .{ .lt = value };
        if (std.mem.eql(u8, op, "le")) break :blk .{ .le = value };
        if (std.mem.eql(u8, op, "gt")) break :blk .{ .gt = value };
        if (std.mem.eql(u8, op, "ge")) break :blk .{ .ge = value };
        return error.Usage;
    };
    if (tokens.next() != null) return error.Usage;
    return .{ .field = field, .op = op_value };
}

fn literal(arena: std.mem.Allocator, kind: Kind, token: []const u8) !predicate.Literal {
    return switch (kind.physical) {
        .int32, .int64 => if (kind.unsigned)
            .{ .unsigned = try std.fmt.parseInt(u64, token, 10) }
        else
            .{ .signed = try std.fmt.parseInt(i64, token, 10) },
        .float, .double => .{ .float = try std.fmt.parseFloat(f64, token) },
        .byte_array => if (token.len > 0 and token[0] == 'x') blk: {
            const bytes = try arena.alloc(u8, (token.len - 1) / 2);
            break :blk .{ .bytes = try std.fmt.hexToBytes(bytes, token[1..]) };
        } else .{ .bytes = token },
        else => error.Usage,
    };
}

fn writeValue(writer: *std.Io.Writer, view: zparq.ColumnView, row: usize, kind: Kind) !void {
    if (view.isNull(row)) return writer.writeByte('-');
    switch (kind.physical) {
        .int32 => {
            const value = (try view.values(i32))[row];
            if (kind.unsigned) try writer.print("{d}", .{@as(u32, @bitCast(value))}) else try writer.print("{d}", .{value});
        },
        .int64 => {
            const value = (try view.values(i64))[row];
            if (kind.unsigned) try writer.print("{d}", .{@as(u64, @bitCast(value))}) else try writer.print("{d}", .{value});
        },
        // A NaN prints as one token: its payload does not identify the row.
        .float => {
            const value = (try view.values(f32))[row];
            if (std.math.isNan(value)) try writer.writeAll("fnan") else try writer.print("f{x:0>8}", .{@as(u32, @bitCast(value))});
        },
        .double => {
            const value = (try view.values(f64))[row];
            if (std.math.isNan(value)) try writer.writeAll("dnan") else try writer.print("d{x:0>16}", .{@as(u64, @bitCast(value))});
        },
        .byte_array => try writer.print("x{x}", .{view.byteArray(row)}),
        else => return error.Usage,
    }
}
