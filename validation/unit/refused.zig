//! Structs that no table can hold. The build compiles this file once for each of them, and expects
//! the message of the library, never a program and never a compiler that gives up.

const zparq = @import("zparq");

const Tree = struct { name: []const u8, children: []const Tree };
const Husband = struct { wife: []const Wife };
const Wife = struct { husband: ?Husband };
const Flags = packed struct { a: bool, b: bool };
const Unaligned = extern struct { a: u8, b: i64 align(1) };
const Open = enum(u8) { x, _ };
const Nothing = struct {};

const rows = .{
    .itself = Tree,
    .each_other = Husband,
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
