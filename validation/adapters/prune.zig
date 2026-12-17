//! `prune` reads fields of a file through a filtered default reader, and writes the rows that it
//! returns to its output, as an Arrow IPC stream. `checks/prune_check.py` compares them with the
//! rows that PyArrow keeps. Every number of a field counts the top-level fields of the file, and
//! a filter names one that is a leaf.

const std = @import("std");
const zparq = @import("zparq");

const support = @import("../support.zig");

const Writer = std.Io.Writer;
const predicate = zparq.predicate;

pub const commands = [_]support.Command{.{ .name = "prune", .run = run, .usage =
    \\[OPTION...] FILE
    \\  --fields 0,3           the fields to read, by default all
    \\  --filter 'FIELD OP'    leaves out rows that do not match, and OP is one of
    \\                         is_null, is_not_null, eq V, lt V, le V, gt V, ge V, between V V.
    \\                         V is a decimal number, or as x6162 the bytes of a byte array
}};

fn run(init: std.process.Init, args: *support.Arguments, out: *Writer) !u8 {
    const arena = init.arena.allocator();
    const options = try args.options(struct { fields: []const usize = &.{}, filter: std.ArrayList([]const u8) = .empty });
    var input: support.Input = try .open(init, try args.take([]const u8));
    defer input.close();
    const terms = try arena.alloc(predicate.Term, options.filter.items.len);
    for (terms, options.filter.items) |*term, text| term.* = try parseTerm(arena, &input.reader, text);

    var stream: zparq.RecordBatchReader = try .init(init.gpa, &input.reader, .{ .fields = options.fields, .filter = terms });
    defer stream.deinit();
    var schema = try stream.arrowSchema();
    defer schema.release.?(&schema);
    var writer: zparq.ipc.StreamWriter = try .init(init.gpa, out, &schema, .{});
    defer writer.deinit();
    while (try stream.nextArray()) |next| {
        var array = next;
        defer array.release.?(&array);
        try writer.writeArray(&array);
    }
    try writer.finish();
    return 0;
}

fn parseTerm(arena: std.mem.Allocator, reader: *const zparq.Reader, text: []const u8) !predicate.Term {
    var words: std.ArrayList([]const u8) = .empty;
    var parts = std.mem.tokenizeScalar(u8, text, ' ');
    while (parts.next()) |part| try words.append(arena, part);
    var args: support.Arguments = .{ .arena = arena, .rest = words.items };

    const number = try args.take(usize);
    var fields: support.Fields = .{ .columns = reader.metadata.columns };
    const leaf = while (fields.next()) |field| {
        if (field.number == number and field.leaves[0].path.len == 1) break field.leaves[0];
    } else return error.Usage;
    const unsigned = isUnsigned(reader.metadata.schema[leaf.node]);
    const op: predicate.Op = switch (try args.take(std.meta.Tag(predicate.Op))) {
        .is_null => .is_null,
        .is_not_null => .is_not_null,
        .between => .{ .between = .{ .lo = try takeLiteral(&args, leaf, unsigned), .hi = try takeLiteral(&args, leaf, unsigned) } },
        inline else => |tag| @unionInit(predicate.Op, @tagName(tag), try takeLiteral(&args, leaf, unsigned)),
    };
    return if (args.rest.len == 0) .{ .field = number, .op = op } else error.Usage;
}

fn takeLiteral(args: *support.Arguments, leaf: zparq.metadata.Column, unsigned: bool) !predicate.Literal {
    switch (leaf.physical_type) {
        .int32, .int64 => return if (unsigned) .{ .unsigned = try args.take(u64) } else .{ .signed = try args.take(i64) },
        .float, .double => return .{ .float = try std.fmt.parseFloat(f64, try args.take([]const u8)) },
        .byte_array => {
            const digits = std.mem.cutPrefix(u8, try args.take([]const u8), "x") orelse return error.Usage;
            return .{ .bytes = try std.fmt.hexToBytes(try args.arena.alloc(u8, digits.len / 2), digits) };
        },
        else => return error.Usage,
    }
}

fn isUnsigned(node: zparq.metadata.SchemaNode) bool {
    if (node.logical_type) |logical| return logical == .integer and !logical.integer.signed;
    return switch (node.converted_type orelse return false) {
        .uint_8, .uint_16, .uint_32, .uint_64 => true,
        else => false,
    };
}
