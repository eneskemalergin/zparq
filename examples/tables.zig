//! The example programs for tables of Zig structs. Each command is one function, and the wiki page
//! on them shows it.
//!
//! `proteins` and `peaks` read files of other tools, a report of DIA-NN and an mzPeak archive.
//! `report` and `spectra` write small ones of the same form, with made-up numbers, so that the wiki
//! has something to read.

const std = @import("std");
const zparq = @import("zparq");

const openMember = @import("main.zig").openMember;

const Out = *std.Io.Writer;
const TableReader = zparq.TableReader;
const TableWriter = zparq.writer.TableWriter;

const usage =
    \\struct FILE              the Zig struct for the rows of a file
    \\proteins REPORT OUT      a report of DIA-NN as a table of proteins, with their runs in a list
    \\peaks ARCHIVE FROM TO    the peaks of an mzPeak archive between two m/z values
    \\report OUT               a small report in the form of DIA-NN
    \\spectra OUT              the peaks of three spectra in the form of mzPeak
    \\
;

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    var buffer: [4096]u8 = undefined;
    var stdout = std.Io.File.stdout().writerStreaming(init.io, &buffer);
    const out = &stdout.interface;
    defer out.flush() catch {};
    const command = if (args.len > 1) args[1] else "";
    if (args.len == 3 and std.mem.eql(u8, command, "struct")) return printStruct(init, out, args[2]);
    if (args.len == 4 and std.mem.eql(u8, command, "proteins")) return proteins(init, out, args[2], args[3]);
    if (args.len == 5 and std.mem.eql(u8, command, "peaks")) return peaks(init, out, args[2], try std.fmt.parseFloat(f64, args[3]), try std.fmt.parseFloat(f64, args[4]));
    if (args.len == 3 and std.mem.eql(u8, command, "report")) return writeReport(init, args[2]);
    if (args.len == 3 and std.mem.eql(u8, command, "spectra")) return writeSpectra(init, args[2]);
    std.debug.print("{s}", .{usage});
    return error.InvalidArgument;
}

fn printStruct(init: std.process.Init, out: Out, path: []const u8) !void {
    const file = try std.Io.Dir.cwd().openFile(init.io, path, .{});
    defer file.close(init.io);
    var reader = try zparq.openFile(init.gpa, init.io, file, .{});
    defer reader.deinit();
    var records = try zparq.RecordBatchReader.init(init.gpa, &reader, .{});
    defer records.deinit();
    var schema = try records.arrowSchema();
    defer schema.release.?(&schema);
    try out.print("const Row = ", .{});
    try printFields(out, &schema, 0);
    try out.print(";\n", .{});
}

fn printFields(out: Out, node: *const zparq.arrow.Schema, depth: usize) !void {
    try out.print("struct {{\n", .{});
    for (node.children.?[0..@intCast(node.n_children)]) |field| {
        try out.splatByteAll(' ', 4 * (depth + 1));
        const name = std.zig.fmtId(std.mem.span(field.name.?));
        if (!hasType(field)) {
            try out.print("// {f}: a type that structs do not have, {s} in Arrow\n", .{ name, std.mem.span(field.format.?) });
            continue;
        }
        try out.print("{f}: ", .{name});
        try printType(out, field, depth + 1);
        try out.print(",\n", .{});
    }
    try out.splatByteAll(' ', 4 * depth);
    try out.print("}}", .{});
}

fn hasType(node: *const zparq.arrow.Schema) bool {
    const format = std.mem.span(node.format.?);
    if (format[0] == '+' and format[1] != 's') return hasType(node.children.?[0]);
    return format[0] != 'd' and format[0] != 'e';
}

fn printType(out: Out, node: *const zparq.arrow.Schema, depth: usize) std.Io.Writer.Error!void {
    const format = std.mem.span(node.format.?);
    if (node.flags & 2 != 0) try out.print("?", .{});
    if (format[0] == '+' and format[1] == 's') return printFields(out, node, depth);
    if (format[0] == '+') {
        const element = node.children.?[0];
        if (element.flags & 2 == 0 and element.format.?[0] == 'C') return out.print("zparq.types.ByteList", .{});
        try out.print("[]const ", .{});
        return printType(out, element, depth);
    }
    if (format[0] == 'w') return out.print("[{s}]u8", .{format[2..]});
    try out.print("{s}", .{switch (format[0]) {
        'b' => "bool",
        'c' => "i8",
        'C', 'n' => "u8",
        's' => "i16",
        'S' => "u16",
        'i' => "i32",
        'I' => "u32",
        'L' => "u64",
        'f' => "f32",
        'g' => "f64",
        'u' => "[]const u8",
        'z' => "zparq.types.Binary",
        't' => if (std.mem.eql(u8, format, "tdD") or std.mem.eql(u8, format, "ttm")) "i32" else "i64",
        else => "i64",
    }});
}

const Precursor = struct {
    Run: []const u8,
    @"Protein.Group": []const u8,
    @"Q.Value": f32,
    @"Precursor.Normalised": f32,
};

const Quantity = struct { run: []const u8, precursors: u32, intensity: f32 };

const Protein = struct { pg_accessions: []const u8, runs: []const Quantity };

fn proteins(init: std.process.Init, out: Out, report: []const u8, path: []const u8) !void {
    const arena = init.arena.allocator();
    const file = try std.Io.Dir.cwd().openFile(init.io, report, .{});
    defer file.close(init.io);
    var reader = try zparq.openFile(init.gpa, init.io, file, .{});
    defer reader.deinit();
    var precursors: TableReader(Precursor) = try .init(init.gpa, &reader, .{});
    defer precursors.deinit();

    var found: std.StringArrayHashMapUnmanaged(std.ArrayList(Quantity)) = .empty;
    var kept: usize = 0;
    while (try precursors.next()) |rows| for (rows) |row| {
        if (row.@"Q.Value" > 0.01) continue;
        kept += 1;
        const protein = try found.getOrPut(arena, row.@"Protein.Group");
        if (!protein.found_existing) {
            protein.key_ptr.* = try arena.dupe(u8, row.@"Protein.Group");
            protein.value_ptr.* = .empty;
        }
        const quantity = for (protein.value_ptr.items) |*known| {
            if (std.mem.eql(u8, known.run, row.Run)) break known;
        } else blk: {
            try protein.value_ptr.append(arena, .{ .run = try arena.dupe(u8, row.Run), .precursors = 0, .intensity = 0 });
            break :blk &protein.value_ptr.items[protein.value_ptr.items.len - 1];
        };
        quantity.precursors += 1;
        quantity.intensity += row.@"Precursor.Normalised";
    };

    var created: Created = undefined;
    try created.open(init.io, path);
    defer created.close();
    var table: TableWriter(Protein) = try .init(init.gpa, &created.sink.interface, .{});
    defer table.deinit();
    for (found.keys(), found.values()) |accessions, runs| try table.append(.{ .pg_accessions = accessions, .runs = runs.items });
    try table.finish();
    try out.print("{d} of {d} rows kept, {d} proteins\n", .{ kept, reader.metadata.num_rows, found.count() });
}

const Peak = struct { point: struct { spectrum_index: u64, mz: f64, intensity: f32 } };

fn peaks(init: std.process.Init, out: Out, path: []const u8, from: f64, to: f64) !void {
    const archive = try std.Io.Dir.cwd().openFile(init.io, path, .{});
    defer archive.close(init.io);
    var reader = try openMember(init, archive, "spectra_peaks.parquet");
    defer reader.deinit();
    const inside = [_]zparq.predicate.Term{.{ .column = reader.findColumn("point.mz"), .op = .{ .between = .{ .lo = .{ .float = from }, .hi = .{ .float = to } } } }};
    var table: TableReader(Peak) = try .init(init.gpa, &reader, .{ .filter = &inside });
    defer table.deinit();
    var count: usize = 0;
    var highest: Peak = .{ .point = .{ .spectrum_index = 0, .mz = 0, .intensity = 0 } };
    while (try table.next()) |rows| for (rows) |peak| {
        if (peak.point.mz < from or peak.point.mz > to) continue;
        count += 1;
        if (peak.point.intensity > highest.point.intensity) highest = peak;
    };
    try out.print("{d} of {d} peaks, the highest at {d:.4} in spectrum {d}\n", .{ count, reader.metadata.num_rows, highest.point.mz, highest.point.spectrum_index });
}

fn writeReport(init: std.process.Init, path: []const u8) !void {
    var created: Created = undefined;
    try created.open(init.io, path);
    defer created.close();
    var table: TableWriter(Precursor) = try .init(init.gpa, &created.sink.interface, .{});
    defer table.deinit();
    for ([_][]const u8{ "P02768", "P01857", "P68871", "P69905;P69906" }, 1..) |protein, p| {
        for ([_][]const u8{ "plasma_01", "plasma_02", "plasma_03" }, 1..) |run, r| for (0..p + 1) |precursor| {
            const passes = (p + r + precursor) % 5 != 0;
            try table.append(.{
                .Run = run,
                .@"Protein.Group" = protein,
                .@"Q.Value" = if (passes) 0.0004 else 0.03,
                .@"Precursor.Normalised" = @floatFromInt(1000 * p + 100 * r + 10 * precursor),
            });
        };
    }
    try table.finish();
}

fn writeSpectra(init: std.process.Init, path: []const u8) !void {
    var created: Created = undefined;
    try created.open(init.io, path);
    defer created.close();
    var table: TableWriter(Peak) = try .init(init.gpa, &created.sink.interface, .{});
    defer table.deinit();
    for (0..3) |spectrum| for (0..200) |i| {
        const mz = 300 + 5.0025 * @as(f64, @floatFromInt(i));
        const intensity: f32 = @floatFromInt(1000 + (spectrum * 131 + i * 37) % 900);
        try table.append(.{ .point = .{ .spectrum_index = spectrum, .mz = mz, .intensity = intensity } });
    };
    try table.finish();
}

const Created = struct {
    io: std.Io,
    file: std.Io.File,
    buffer: [64 * 1024]u8,
    sink: std.Io.File.Writer,

    fn open(created: *Created, io: std.Io, path: []const u8) !void {
        created.io = io;
        created.file = try std.Io.Dir.cwd().createFile(io, path, .{});
        created.sink = created.file.writerStreaming(io, &created.buffer);
    }

    fn close(created: *Created) void {
        created.file.close(created.io);
    }
};
