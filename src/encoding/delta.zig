//! Decodes delta-packed integers and the lengths used by delta byte arrays.

const std = @import("std");
const thrift = @import("../thrift.zig");

pub const Error = error{CorruptPage};

/// Writes exactly out.len values and returns the encoded byte count, including
/// the final used miniblock's padding. Arithmetic wraps at the physical width.
pub fn decode(comptime T: type, src: []const u8, out: []T) Error!usize {
    if (out.len == 0 and src.len == 0) return 0;
    const U = @Int(.unsigned, @bitSizeOf(T));
    var reader = thrift.Reader.init(src);
    const block = reader.readVarint() catch return error.CorruptPage;
    const minis = reader.readVarint() catch return error.CorruptPage;
    const count = reader.readVarint() catch return error.CorruptPage;
    if (block == 0 or block > std.math.maxInt(u32) or block % 128 != 0 or minis == 0 or minis > block or block % minis != 0 or (block / minis) % 32 != 0 or count != out.len) return error.CorruptPage;
    const first = reader.readI64() catch return error.CorruptPage;
    var previous = std.math.cast(T, first) orelse return error.CorruptPage;
    if (out.len == 0) return reader.pos;
    out[0] = previous;
    var written: usize = 1;
    const per_mini: usize = @intCast(block / minis);
    while (written < out.len) {
        const minimum = reader.readI64() catch return error.CorruptPage;
        const delta = std.math.cast(T, minimum) orelse return error.CorruptPage;
        if (minis > reader.remaining()) return error.CorruptPage;
        const widths = src[reader.pos..][0..@intCast(minis)];
        reader.pos += @intCast(minis);
        for (widths) |width| {
            if (written == out.len) break;
            if (width > @bitSizeOf(T)) return error.CorruptPage;
            const length = std.math.mul(usize, per_mini / 8, width) catch return error.CorruptPage;
            if (length > reader.remaining()) return error.CorruptPage;
            const data = src[reader.pos..][0..length];
            reader.pos += length;
            const take = @min(per_mini, out.len - written);
            for (0..take) |i| {
                var value: U = 0;
                for (0..width) |b| {
                    const bit = i * width + b;
                    value |= @as(U, (data[bit / 8] >> @intCast(bit % 8)) & 1) << @intCast(b);
                }
                previous +%= delta +% @as(T, @bitCast(value));
                out[written] = previous;
                written += 1;
            }
        }
    }
    return reader.pos;
}

test "[edge] - [delta integers]: wraps physical values and rejects truncated miniblocks" {
    // 128-value blocks, four 32-value miniblocks, three values starting at 1.
    const encoded = [_]u8{ 0x80, 1, 4, 3, 2, 2, 0, 0xff, 0xff, 0xff };
    var values: [3]i32 = undefined;
    try std.testing.expectEqual(encoded.len, try decode(i32, &encoded, &values));
    try std.testing.expectEqualSlices(i32, &.{ 1, 2, 3 }, &values);
    for (0..encoded.len) |end| try std.testing.expectError(error.CorruptPage, decode(i32, encoded[0..end], &values));
    const wrapping = [_]u8{ 0x80, 1, 4, 2, 0xfe, 0xff, 0xff, 0xff, 0x0f, 2, 0, 0, 0, 0 };
    var pair: [2]i32 = undefined;
    _ = try decode(i32, &wrapping, &pair);
    try std.testing.expectEqualSlices(i32, &.{ std.math.maxInt(i32), std.math.minInt(i32) }, &pair);
}
