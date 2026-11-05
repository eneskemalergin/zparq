//! Encodes BYTE_STREAM_SPLIT pages: byte k of every value goes into stream k,
//! and the streams follow one another. The decoder is in decode.zig.

const std = @import("std");

pub const EncodeError = std.Io.Writer.Error || std.mem.Allocator.Error;

/// Writes `plain`, PLAIN values of `width` bytes each, as BYTE_STREAM_SPLIT.
pub fn encode(allocator: std.mem.Allocator, out: *std.Io.Writer, plain: []const u8, width: usize) EncodeError!void {
    std.debug.assert(width > 0 and plain.len % width == 0);
    const count = plain.len / width;
    const streams = try allocator.alloc(u8, plain.len);
    defer allocator.free(streams);
    for (0..width) |lane| {
        for (0..count) |i| streams[lane * count + i] = plain[i * width + lane];
    }
    try out.writeAll(streams);
}

test "[unit] - [byte stream split encoder]: lane k holds byte k of every value" {
    const plain = [_]u8{ 1, 2, 3, 4, 5, 6, 7, 8 };
    var buffer: [8]u8 = undefined;
    var out = std.Io.Writer.fixed(&buffer);
    try encode(std.testing.allocator, &out, &plain, 4);
    try std.testing.expectEqualSlices(u8, &.{ 1, 5, 2, 6, 3, 7, 4, 8 }, out.buffered());
}
