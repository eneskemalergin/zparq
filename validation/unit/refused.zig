//! Structs that cannot be a table. The build compiles this file once for each of them and expects
//! the error message of the library.

const zparq = @import("zparq");

const Tree = struct { name: []const u8, children: []const Tree };
const Parent = struct { children: []const Child };
const Child = struct { parent: ?Parent };
const Flags = packed struct { a: bool, b: bool };
const Unaligned = extern struct { a: u8, b: i64 align(1) };
const Open = enum(u8) { x, _ };
const Nothing = struct {};

const rows = .{
    .itself = Tree,
    .each_other = Parent,
    .flags = struct { id: u32, flags: Flags },
    .unaligned = Unaligned,
    .odd_integer = struct { a: u7 },
    .writable = struct { a: []u8 },
    .array = struct { a: [3]f32 },
    .open_enum = struct { a: Open },
    .nothing = Nothing,
    .number = i32,
};

comptime {
    _ = zparq.writer.TableWriter(@field(rows, @import("options").row));
}
