//! Decompresses page bytes for the codec named by a column chunk.
//!
//! The caller passes an output buffer whose length is the page's declared
//! uncompressed size. A codec that produces a different length returns
//! `error.DecompressedSizeMismatch`; malformed input returns
//! `error.CorruptCompressedData`. Codec state that outlives one page, such
//! as a decoder window, lives in `Scratch` and is reused across pages.

const std = @import("std");

const metadata = @import("metadata.zig");

pub const Error = error{
    UnsupportedCompression,
    DecompressedSizeMismatch,
    CorruptCompressedData,
    OutOfMemory,
};

/// Decoder state reused across pages. Owned by the reader's decode scratch.
pub const Scratch = struct {
    window: std.ArrayList(u8) = .empty,
    pub fn deinit(scratch: *Scratch, allocator: std.mem.Allocator) void {
        scratch.window.deinit(allocator);
        scratch.* = undefined;
    }
};

pub fn isSupported(codec: metadata.Codec) bool {
    return codec == .uncompressed or codec == .snappy or codec == .gzip or codec == .zstd;
}

/// Decompresses `src` into exactly `dst.len` bytes. `allocator` grows
/// `scratch`.
pub fn decompress(allocator: std.mem.Allocator, scratch: *Scratch, codec: metadata.Codec, src: []const u8, dst: []u8) Error!void {
    switch (codec) {
        .uncompressed => {
            if (src.len != dst.len) return error.DecompressedSizeMismatch;
            @memcpy(dst, src);
        },
        .snappy => try decodeSnappy(src, dst),
        .gzip => try decodeGzip(src, dst),
        .zstd => try decodeZstd(allocator, scratch, src, dst),
        else => return error.UnsupportedCompression,
    }
}

fn decodeZstd(allocator: std.mem.Allocator, scratch: *Scratch, src: []const u8, dst: []u8) Error!void {
    const zstd = std.compress.zstd;
    var position: usize = 0;
    var written: usize = 0;
    if (src.len == 0) return error.CorruptCompressedData;
    while (position < src.len) {
        var input = std.Io.Reader.fixed(src[position..]);
        const magic = input.takeInt(u32, .little) catch return error.CorruptCompressedData;
        if (magic >= 0x184d2a50 and magic <= 0x184d2a5f) {
            const length = input.takeInt(u32, .little) catch return error.CorruptCompressedData;
            if (length > src.len - position - input.seek) return error.CorruptCompressedData;
            position += input.seek + length;
            continue;
        }
        if (magic != 0xfd2fb528) return error.CorruptCompressedData;
        const header = zstd.Decompress.Frame.Zstandard.Header.decode(&input) catch return error.CorruptCompressedData;
        if (header.dictionary_id != null and header.dictionary_id.? != 0) return error.UnsupportedCompression;
        const window = header.windowSize() orelse return error.CorruptCompressedData;
        if (window > std.math.maxInt(u32) - zstd.block_size_max) return error.UnsupportedCompression;
        if (header.content_size) |size| if (size > dst.len - written) return error.DecompressedSizeMismatch;
        while (true) {
            const block = input.takeInt(u24, .little) catch return error.CorruptCompressedData;
            const kind = (block >> 1) & 3;
            if (kind == 3 or block >> 3 > zstd.block_size_max) return error.CorruptCompressedData;
            const size: usize = if (kind == 1) 1 else block >> 3;
            _ = input.take(size) catch return error.CorruptCompressedData;
            if (block & 1 != 0) break;
        }
        const checksum = if (header.descriptor.content_checksum_flag) input.takeInt(u32, .little) catch return error.CorruptCompressedData else null;
        const frame = src[position..][0..input.seek];
        try scratch.window.resize(allocator, @as(usize, @intCast(window)) + zstd.block_size_max);
        var encoded = std.Io.Reader.fixed(frame);
        var decoder = zstd.Decompress.init(&encoded, scratch.window.items, .{ .window_len = @intCast(window) });
        var output = std.Io.Writer.fixed(dst[written..]);
        _ = decoder.reader.streamRemaining(&output) catch |err| return if (err == error.WriteFailed) error.DecompressedSizeMismatch else error.CorruptCompressedData;
        const bytes = output.buffered();
        if (checksum) |expected| {
            if (@as(u32, @truncate(std.hash.XxHash64.hash(0, bytes))) != expected) return error.CorruptCompressedData;
        }
        written += bytes.len;
        position += frame.len;
    }
    if (written != dst.len) return error.DecompressedSizeMismatch;
}

fn decodeGzip(src: []const u8, dst: []u8) Error!void {
    var input = std.Io.Reader.fixed(src);
    var written: usize = 0;
    if (src.len == 0) return error.CorruptCompressedData;
    while (input.seek < src.len) {
        try checkGzipHeader(src[input.seek..]);
        var output = std.Io.Writer.fixed(dst[written..]);
        var decoder = std.compress.flate.Decompress.init(&input, .gzip, &.{});
        _ = decoder.reader.streamRemaining(&output) catch |err| return if (err == error.WriteFailed) error.DecompressedSizeMismatch else error.CorruptCompressedData;
        const bytes = output.buffered();
        const footer = decoder.container_metadata.gzip;
        if (footer.count != @as(u32, @truncate(bytes.len)) or footer.crc != std.hash.Crc32.hash(bytes)) return error.CorruptCompressedData;
        written += bytes.len;
    }
    if (written != dst.len) return error.DecompressedSizeMismatch;
}

fn checkGzipHeader(src: []const u8) Error!void {
    if (src.len < 10 or src[0] != 0x1f or src[1] != 0x8b or src[2] != 8 or src[3] & 0xe0 != 0) return error.CorruptCompressedData;
    const flags = src[3];
    var pos: usize = 10;
    if (flags & 4 != 0) {
        if (src.len - pos < 2) return error.CorruptCompressedData;
        const length = std.mem.readInt(u16, src[pos..][0..2], .little);
        pos += 2;
        if (length > src.len - pos) return error.CorruptCompressedData;
        pos += length;
    }
    for ([_]u8{ 8, 16 }) |flag| {
        if (flags & flag == 0) continue;
        const end = std.mem.indexOfScalarPos(u8, src, pos, 0) orelse return error.CorruptCompressedData;
        pos = end + 1;
    }
    if (flags & 2 != 0) {
        if (src.len - pos < 2) return error.CorruptCompressedData;
        const expected: u16 = @truncate(std.hash.Crc32.hash(src[0..pos]));
        if (std.mem.readInt(u16, src[pos..][0..2], .little) != expected) return error.CorruptCompressedData;
    }
}

/// Decodes one raw Snappy block into the caller's separate output buffer.
fn decodeSnappy(src: []const u8, dst: []u8) Error!void {
    var pos: usize = 0;
    var declared: u32 = 0;
    for (0..5) |i| {
        if (pos == src.len) return error.CorruptCompressedData;
        const byte = src[pos];
        pos += 1;
        if (i == 4 and byte > 0x0f) return error.CorruptCompressedData;
        declared |= @as(u32, byte & 0x7f) << @intCast(i * 7);
        if (byte & 0x80 == 0) break;
    }
    if (declared != dst.len) return error.DecompressedSizeMismatch;

    var written: usize = 0;
    while (pos < src.len) {
        const tag = src[pos];
        pos += 1;
        if (tag & 3 == 0) {
            var length: usize = tag >> 2;
            if (length >= 60) {
                const width = length - 59;
                if (width > src.len - pos) return error.CorruptCompressedData;
                var value: u32 = 0;
                for (src[pos..][0..width], 0..) |byte, i| value |= @as(u32, byte) << @intCast(i * 8);
                pos += width;
                length = value;
            }
            length = std.math.add(usize, length, 1) catch return error.CorruptCompressedData;
            if (length > src.len - pos or length > dst.len - written) return error.CorruptCompressedData;
            @memcpy(dst[written..][0..length], src[pos..][0..length]);
            pos += length;
            written += length;
            continue;
        }

        var length: usize = undefined;
        const offset: usize = switch (tag & 3) {
            1 => blk: {
                if (pos == src.len) return error.CorruptCompressedData;
                length = 4 + @as(usize, (tag >> 2) & 7);
                const value = (@as(usize, tag & 0xe0) << 3) | src[pos];
                pos += 1;
                break :blk value;
            },
            2 => blk: {
                if (src.len - pos < 2) return error.CorruptCompressedData;
                length = 1 + @as(usize, tag >> 2);
                const value = std.mem.readInt(u16, src[pos..][0..2], .little);
                pos += 2;
                break :blk value;
            },
            3 => blk: {
                if (src.len - pos < 4) return error.CorruptCompressedData;
                length = 1 + @as(usize, tag >> 2);
                const value = std.mem.readInt(u32, src[pos..][0..4], .little);
                pos += 4;
                break :blk value;
            },
            else => unreachable,
        };
        if (offset == 0 or offset > written or length > dst.len - written) return error.CorruptCompressedData;
        const start = written - offset;
        const end = written + length;
        if (offset == 1) {
            @memset(dst[written..end], dst[start]);
        } else {
            var cursor = written;
            while (cursor < end) {
                // Each copy ends before its destination. Newly produced bytes
                // extend the prefix available to the next overlapping match.
                const take = @min(cursor - start, end - cursor);
                @memcpy(dst[cursor..][0..take], dst[start..][0..take]);
                cursor += take;
            }
        }
        written = end;
    }
    if (written != dst.len) return error.CorruptCompressedData;
}

test "[property] - [gzip]: validates independent members, checksums, and every truncation" {
    const member = [_]u8{ 0x1f, 0x8b, 0x08, 0, 0, 0, 0, 0, 2, 0xff, 0x4b, 0x4c, 0x4a, 0x4e, 4, 0x23, 0, 0x18, 0x48, 0x2d, 0x46, 9, 0, 0, 0 };
    var output: [18]u8 = undefined;
    try decodeGzip(&member, output[0..9]);
    try std.testing.expectEqualStrings("abcabcabc", output[0..9]);
    try decodeGzip(&(member ++ member), &output);
    try std.testing.expectEqualStrings("abcabcabcabcabcabc", &output);
    for (0..member.len) |end| try std.testing.expectError(error.CorruptCompressedData, decodeGzip(member[0..end], output[0..9]));
    var corrupt = member;
    corrupt[17] ^= 1;
    try std.testing.expectError(error.CorruptCompressedData, decodeGzip(&corrupt, output[0..9]));
    try std.testing.expectError(error.DecompressedSizeMismatch, decodeGzip(&member, output[0..8]));
}

test "[unit] - [snappy]: decodes literals and every copy tag" {
    var out: [65]u8 = undefined;
    try decodeSnappy(&.{0}, out[0..0]);
    try decodeSnappy(&.{ 9, 8, 'a', 'b', 'c', 9, 3 }, out[0..9]);
    try std.testing.expectEqualStrings("abcabcabc", out[0..9]);
    try decodeSnappy(&.{ 65, 0, 'x', 254, 1, 0 }, &out);
    try std.testing.expectEqualStrings(&([_]u8{'x'} ** 65), &out);
    try decodeSnappy(&.{ 6, 8, 'a', 'b', 'c', 11, 3, 0, 0, 0 }, out[0..6]);
    try std.testing.expectEqualStrings("abcabc", out[0..6]);

    for (1..5) |width| {
        var encoded = [_]u8{0} ** 70;
        encoded[0] = 64;
        encoded[1] = @intCast((59 + width) << 2);
        encoded[2] = 63;
        @memset(encoded[2 + width ..][0..64], 'y');
        try decodeSnappy(encoded[0 .. 2 + width + 64], out[0..64]);
        try std.testing.expectEqualStrings(&([_]u8{'y'} ** 64), out[0..64]);
    }
}

test "[property] - [snappy]: overlapping copies reproduce their seed pattern" {
    var encoded: [136]u8 = undefined;
    var out: [128]u8 = undefined;
    for (1..65) |offset| {
        for (1..65) |length| {
            const total = offset + length;
            var pos: usize = 1;
            encoded[0] = @intCast(total & 0x7f);
            if (total >= 128) {
                encoded[0] |= 0x80;
                encoded[1] = 1;
                pos += 1;
            }
            if (offset <= 60) {
                encoded[pos] = @intCast((offset - 1) << 2);
                pos += 1;
            } else {
                encoded[pos] = 240;
                encoded[pos + 1] = @intCast(offset - 1);
                pos += 2;
            }
            for (0..offset) |i| encoded[pos + i] = @intCast(i);
            pos += offset;
            encoded[pos] = @intCast(((length - 1) << 2) | 2);
            encoded[pos + 1] = @intCast(offset);
            encoded[pos + 2] = 0;
            pos += 3;
            try decodeSnappy(encoded[0..pos], out[0..total]);
            for (out[0..total], 0..) |byte, i| try std.testing.expectEqual(@as(u8, @intCast(i % offset)), byte);
        }
    }
}

test "[failure] - [snappy]: rejects truncation, invalid offsets, and size mismatches" {
    var out: [9]u8 = undefined;
    const valid = [_]u8{ 9, 8, 'a', 'b', 'c', 9, 3 };
    for (0..valid.len) |end| {
        try std.testing.expectError(error.CorruptCompressedData, decodeSnappy(valid[0..end], &out));
    }
    for ([_][]const u8{
        &.{ 1, 1, 0 },                        &.{ 1, 2, 1, 0 },    &.{ 1, 3, 1, 0, 0, 0 },
        &.{ 1, 240 },                         &.{ 1, 0 },          &.{ 1, 4, 'a', 'b' },
        &.{ 0xff, 0xff, 0xff, 0xff, 0x10 },   &.{ 1, 3, 1, 0, 0 }, &.{ 1, 254, 1 },
        &.{ 1, 252, 0xff, 0xff, 0xff, 0xff },
    }) |bytes| try std.testing.expectError(error.CorruptCompressedData, decodeSnappy(bytes, out[0..1]));
    try std.testing.expectError(error.DecompressedSizeMismatch, decodeSnappy(&.{0}, out[0..1]));
    try std.testing.expectError(error.CorruptCompressedData, decodeSnappy(&.{ 0, 0, 'x' }, out[0..0]));
}

test "[edge] - [snappy]: accepts copy offsets beyond 64 KiB" {
    const literal_len = 65_537;
    const encoded = try std.testing.allocator.alloc(u8, literal_len + 12);
    defer std.testing.allocator.free(encoded);
    const out = try std.testing.allocator.alloc(u8, literal_len + 1);
    defer std.testing.allocator.free(out);
    // Output length 65538; a 3-byte literal length; COPY_4 at offset 65537.
    @memcpy(encoded[0..7], &[_]u8{ 0x82, 0x80, 4, 248, 0, 0, 1 });
    for (encoded[7..][0..literal_len], 0..) |*byte, i| byte.* = @intCast(i % 251);
    @memcpy(encoded[7 + literal_len ..], &[_]u8{ 3, 1, 0, 1, 0 });
    try decodeSnappy(encoded, out);
    try std.testing.expectEqualSlices(u8, encoded[7..][0..literal_len], out[0..literal_len]);
    try std.testing.expectEqual(@as(u8, 0), out[literal_len]);
}

test "[property] - [snappy]: bounded arbitrary input never writes outside output" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    const random = prng.random();
    var input: [40]u8 = undefined;
    var guarded: [66]u8 = undefined;
    for (0..2000) |_| {
        random.bytes(&input);
        const len = random.uintAtMost(usize, 64);
        @memset(&guarded, 0xa5);
        decodeSnappy(input[0..random.uintAtMost(usize, input.len)], guarded[1..][0..len]) catch |err| {
            try std.testing.expect(err == error.CorruptCompressedData or err == error.DecompressedSizeMismatch);
        };
        try std.testing.expectEqual(@as(u8, 0xa5), guarded[0]);
        for (guarded[len + 1 ..]) |byte| try std.testing.expectEqual(@as(u8, 0xa5), byte);
    }
}

test "[property] - [zstd]: validates frame sizes, concatenation, checksums, and truncation" {
    const raw = [_]u8{ 0x28, 0xb5, 0x2f, 0xfd, 0x20, 3, 0x19, 0, 0, 'a', 'b', 'c' };
    var scratch: Scratch = .{};
    defer scratch.deinit(std.testing.allocator);
    var output: [6]u8 = undefined;
    try decodeZstd(std.testing.allocator, &scratch, &(raw ++ raw), &output);
    try std.testing.expectEqualStrings("abcabc", &output);
    for (0..raw.len) |end| try std.testing.expectError(error.CorruptCompressedData, decodeZstd(std.testing.allocator, &scratch, raw[0..end], output[0..3]));
    var checked: [raw.len + 4]u8 = undefined;
    @memcpy(checked[0..raw.len], &raw);
    checked[4] |= 4;
    std.mem.writeInt(u32, checked[raw.len..], @truncate(std.hash.XxHash64.hash(0, "abc")), .little);
    try decodeZstd(std.testing.allocator, &scratch, &checked, output[0..3]);
    checked[raw.len] ^= 1;
    try std.testing.expectError(error.CorruptCompressedData, decodeZstd(std.testing.allocator, &scratch, &checked, output[0..3]));
    try std.testing.expectError(error.DecompressedSizeMismatch, decodeZstd(std.testing.allocator, &scratch, &raw, output[0..2]));
    try std.testing.expectError(error.DecompressedSizeMismatch, decodeZstd(std.testing.allocator, &scratch, &raw, &output));
}
