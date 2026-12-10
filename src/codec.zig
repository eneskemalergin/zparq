//! Decompresses page bytes for the codec named by a column chunk, and compresses
//! the pages the writer makes.
//!
//! The caller passes an output buffer whose length is the page's declared
//! uncompressed size. A codec that produces a different length returns
//! `error.DecompressedSizeMismatch`; malformed input returns
//! `error.CorruptCompressedData`. Codec state that outlives one page, such
//! as a decoder window, lives in `Scratch` and is reused across pages.

const std = @import("std");
const c = @import("clib.zig");

const brotli = @import("brotli.zig");
const compat = @import("compat.zig");
const metadata = @import("metadata.zig");

pub const Error = error{
    UnsupportedCompression,
    DecompressedSizeMismatch,
    CorruptCompressedData,
    OutOfMemory,
};

/// Decoder state reused across pages. Owned by the reader's decode scratch.
pub const Scratch = struct {
    /// libzstd decompression context, created on the first zstd page. Its
    /// window and tables are allocated by libzstd, outside `allocator`.
    zstd_context: ?*c.ZstdContext = null,
    /// libdeflate decompressor, created on the first gzip page. Its tables are
    /// allocated by libdeflate, outside `allocator`.
    gzip: ?*c.Decompressor = null,
    pub fn deinit(scratch: *Scratch, allocator: std.mem.Allocator) void {
        _ = allocator;
        if (scratch.zstd_context) |context| _ = c.ZSTD_freeDCtx(context);
        if (scratch.gzip) |decompressor| c.libdeflate_free_decompressor(decompressor);
        scratch.* = undefined;
    }
};

/// Whether zparq reads and writes pages of `codec`. LZ4 (codec 5) is written in its Hadoop
/// framing, one frame per page; LZ4_RAW is the format's own successor.
pub fn isSupported(codec: metadata.Codec) bool {
    return switch (codec) {
        .uncompressed, .snappy, .gzip, .zstd, .lz4, .lz4_raw, .brotli => true,
        else => false,
    };
}

/// Decompresses `src` into exactly `dst.len` bytes. The zstd and gzip contexts
/// of `scratch` are created on their codec's first page and kept for the next.
pub fn decompress(scratch: *Scratch, codec: metadata.Codec, src: []const u8, dst: []u8) Error!void {
    switch (codec) {
        .uncompressed => {
            if (src.len != dst.len) return error.DecompressedSizeMismatch;
            @memcpy(dst, src);
        },
        .snappy => try decodeSnappy(src, dst),
        .gzip => try decodeGzip(scratch, src, dst),
        .zstd => try decodeZstd(scratch, src, dst),
        .lz4 => try decodeLz4Hadoop(src, dst),
        .lz4_raw => try decodeLz4Block(src, dst),
        .brotli => try brotli.decode(src, dst),
        else => return error.UnsupportedCompression,
    }
}

/// The stored bytes of a page that are read as they are decoded, in pieces.
pub const Pieces = struct {
    context: *anyopaque,
    /// Returns the next piece and sets its length, or returns null when it cannot be
    /// read. A piece stays valid until the next call. The first one holds at least
    /// 5 bytes, or the whole page.
    next: *const fn (context: *anyopaque, length: *usize) callconv(.c) ?[*]const u8,
    /// Bytes of all pieces together.
    len: usize,
};

/// Whether `decompressPieces` decodes `codec`.
pub fn readsPieces(codec: metadata.Codec) bool {
    return codec == .snappy;
}

/// Decompresses a page whose stored bytes come in pieces into exactly `dst.len` bytes.
pub fn decompressPieces(codec: metadata.Codec, pieces: Pieces, dst: []u8) Error!void {
    if (!readsPieces(codec)) return error.UnsupportedCompression;
    switch (c.zparq_snappy_uncompress_pieces(pieces.context, pieces.next, pieces.len, dst.ptr, dst.len)) {
        0 => {},
        2 => return error.DecompressedSizeMismatch,
        else => return error.CorruptCompressedData,
    }
}

fn decodeZstd(scratch: *Scratch, src: []const u8, dst: []u8) Error!void {
    if (src.len == 0) return error.CorruptCompressedData;
    const context = scratch.zstd_context orelse blk: {
        const created = c.ZSTD_createDCtx() orelse return error.OutOfMemory;
        scratch.zstd_context = created;
        break :blk created;
    };
    // Decodes every frame of `src`, skipping skippable frames, into `dst`.
    const written = c.ZSTD_decompressDCtx(context, dst.ptr, dst.len, src.ptr, src.len);
    if (c.ZSTD_isError(written) != 0) return switch (c.ZSTD_getErrorCode(written)) {
        c.zstd_error_dst_size_too_small => error.DecompressedSizeMismatch,
        c.zstd_error_dictionary_wrong => error.UnsupportedCompression,
        else => error.CorruptCompressedData,
    };
    if (written != dst.len) return error.DecompressedSizeMismatch;
}

/// Decodes one or more gzip members into `dst`. libdeflate checks each
/// member's header, deflate data, CRC-32, and length; a member that ends early
/// or is followed by bytes that are not a member is `CorruptCompressedData`.
fn decodeGzip(scratch: *Scratch, src: []const u8, dst: []u8) Error!void {
    if (src.len == 0) return error.CorruptCompressedData;
    const decompressor = scratch.gzip orelse blk: {
        const created = c.libdeflate_alloc_decompressor() orelse return error.OutOfMemory;
        scratch.gzip = created;
        break :blk created;
    };
    var used: usize = 0;
    var written: usize = 0;
    while (used < src.len) {
        var consumed: usize = 0;
        var produced: usize = 0;
        const result = c.libdeflate_gzip_decompress_ex(decompressor, src.ptr + used, src.len - used, dst.ptr + written, dst.len - written, &consumed, &produced);
        switch (result) {
            c.libdeflate_success => {},
            c.libdeflate_insufficient_space => return error.DecompressedSizeMismatch,
            else => return error.CorruptCompressedData,
        }
        used += consumed;
        written += produced;
    }
    if (written != dst.len) return error.DecompressedSizeMismatch;
}

/// Zstd level used when the writer sets none.
pub const default_zstd_level = 3;
/// Brotli quality used when the writer sets none.
pub const default_brotli_quality = 4;

/// The level options of a codec: the accepted range and the default.
pub const LevelRange = struct { min: i32, max: i32, default: i32 };

/// The level range of a codec that takes a level, or null when it takes none.
pub fn levelRange(codec: metadata.Codec) ?LevelRange {
    return switch (codec) {
        .zstd => .{ .min = 1, .max = 22, .default = default_zstd_level },
        .brotli => .{ .min = 0, .max = 11, .default = default_brotli_quality },
        else => null,
    };
}

/// How the pages of a column are compressed.
pub const Compression = struct {
    codec: metadata.Codec = .uncompressed,
    /// Zstd level or Brotli quality; null selects the codec's default.
    level: ?i32 = null,

    /// Fails for a codec that is not written, and for a level that the codec does not take.
    pub fn check(compression: Compression) error{ UnsupportedCompression, LevelOutOfRange }!void {
        if (!isSupported(compression.codec)) return error.UnsupportedCompression;
        const level = compression.level orelse return;
        const range = levelRange(compression.codec) orelse return error.UnsupportedCompression;
        if (level < range.min or level > range.max) return error.LevelOutOfRange;
    }
};

pub const EncodeError = error{ OutOfMemory, OutputTooSmall, CompressionFailed, UnsupportedCompression };

/// Compresses pages, one at a time. Compressor state that the library keeps
/// between calls is created on the codec's first page and reused: the gzip
/// compressor (libdeflate level 1) and the Zstd context, which takes any level.
/// `deinit` frees both. Snappy and LZ4_RAW and LZ4 calls are stateless, and
/// Brotli's one-shot call creates its state for each page.
pub const Encoder = struct {
    gzip: ?*c.Compressor = null,
    zstd: ?*c.ZstdCompressor = null,

    pub fn deinit(encoder: *Encoder) void {
        if (encoder.gzip) |compressor| c.libdeflate_free_compressor(compressor);
        if (encoder.zstd) |context| _ = c.ZSTD_freeCCtx(context);
        encoder.* = undefined;
    }

    /// An upper bound on the compressed size of `len` bytes, so the caller can
    /// reserve the output before compressing. Zero when the codec cannot encode.
    pub fn maxCompressedSize(codec: metadata.Codec, len: usize) usize {
        return switch (codec) {
            .gzip => len + len / 8 + 1024,
            .zstd => c.ZSTD_compressBound(len),
            .snappy => c.snappy_max_compressed_length(len),
            .lz4_raw => lz4BlockBound(len),
            .lz4 => blk: {
                const block = lz4BlockBound(len);
                break :blk if (block == 0) 0 else lz4_frame_header + block;
            },
            .brotli => brotli.maxCompressedSize(len),
            else => 0,
        };
    }

    /// Writes the compressed form of `src` into `dst` and returns its length.
    /// `dst` should hold `maxCompressedSize` bytes; `error.OutputTooSmall`
    /// reports a shorter `dst`.
    pub fn compress(encoder: *Encoder, compression: Compression, src: []const u8, dst: []u8) EncodeError!usize {
        // Snappy writes without a capacity check, so every codec gets the bound first.
        if (dst.len < maxCompressedSize(compression.codec, src.len)) return error.OutputTooSmall;
        switch (compression.codec) {
            .gzip => {
                const compressor = encoder.gzip orelse blk: {
                    const created = c.libdeflate_alloc_compressor(1) orelse return error.OutOfMemory;
                    encoder.gzip = created;
                    break :blk created;
                };
                const size = c.libdeflate_gzip_compress(compressor, src.ptr, src.len, dst.ptr, dst.len);
                if (size == 0) return error.OutputTooSmall;
                return size;
            },
            .zstd => {
                const context = encoder.zstd orelse blk: {
                    const created = c.ZSTD_createCCtx() orelse return error.OutOfMemory;
                    encoder.zstd = created;
                    break :blk created;
                };
                const level: c_int = @intCast(compression.level orelse default_zstd_level);
                const size = c.ZSTD_compressCCtx(context, dst.ptr, dst.len, src.ptr, src.len, level);
                if (c.ZSTD_isError(size) != 0) return switch (c.ZSTD_getErrorCode(size)) {
                    c.zstd_error_dst_size_too_small => error.OutputTooSmall,
                    else => error.CompressionFailed,
                };
                return size;
            },
            .snappy => {
                var size = dst.len;
                if (c.snappy_compress(src.ptr, src.len, dst.ptr, &size) != 0) return error.CompressionFailed;
                return size;
            },
            .lz4_raw => return compressLz4Block(src, dst),
            .lz4 => {
                if (dst.len < lz4_frame_header) return error.OutputTooSmall;
                const length = std.math.cast(u32, src.len) orelse return error.CompressionFailed;
                const size = try compressLz4Block(src, dst[lz4_frame_header..]);
                std.mem.writeInt(u32, dst[0..4], length, .big);
                std.mem.writeInt(u32, dst[4..8], @intCast(size), .big);
                return lz4_frame_header + size;
            },
            .brotli => return brotli.encode(src, dst, compression.level orelse default_brotli_quality),
            else => return error.UnsupportedCompression,
        }
    }
};

/// Decodes one raw Snappy block into the caller's separate output buffer,
/// with libsnappy (the system library, or the vendored one; see build.zig).
/// The block's declared length must equal `dst.len`.
fn decodeSnappy(src: []const u8, dst: []u8) Error!void {
    var declared: usize = 0;
    if (c.snappy_uncompressed_length(src.ptr, src.len, &declared) != 0) return error.CorruptCompressedData;
    if (declared != dst.len) return error.DecompressedSizeMismatch;
    var written = dst.len;
    if (c.snappy_uncompress(src.ptr, src.len, dst.ptr, &written) != 0) return error.CorruptCompressedData;
    if (written != dst.len) return error.DecompressedSizeMismatch;
}

/// The size of one Hadoop LZ4 frame's header: the input size and the block size,
/// each a big-endian u32.
const lz4_frame_header = 8;

/// An upper bound on the LZ4 block of `len` input bytes, or 0 when it has none.
fn lz4BlockBound(len: usize) usize {
    const size = std.math.cast(c_int, len) orelse return 0;
    const bound = c.LZ4_compressBound(size);
    return if (bound <= 0) 0 else @intCast(bound);
}

/// Writes `src` as one LZ4 block into `dst`, and returns its length.
fn compressLz4Block(src: []const u8, dst: []u8) EncodeError!usize {
    const input = std.math.cast(c_int, src.len) orelse return error.CompressionFailed;
    const capacity = std.math.cast(c_int, dst.len) orelse return error.OutputTooSmall;
    const size = c.LZ4_compress_default(src.ptr, dst.ptr, input, capacity);
    if (size <= 0) return error.CompressionFailed;
    return @intCast(size);
}

/// Decodes an `LZ4_RAW` page: one LZ4 block whose output is exactly `dst`,
/// with liblz4's bounds-checked decoder. A block that is malformed or would
/// write past `dst` is an error.
fn decodeLz4Block(src: []const u8, dst: []u8) Error!void {
    if (src.len == 0) return error.CorruptCompressedData;
    const size = std.math.cast(c_int, src.len) orelse return error.CorruptCompressedData;
    const capacity = std.math.cast(c_int, dst.len) orelse return error.DecompressedSizeMismatch;
    const written = c.LZ4_decompress_safe(src.ptr, dst.ptr, size, capacity);
    if (written < 0) return error.CorruptCompressedData;
    if (@as(usize, @intCast(written)) != dst.len) return error.DecompressedSizeMismatch;
}

/// Decodes an `LZ4` (codec 5) page. The page is read as Hadoop frames when
/// they account for every byte; any other page is one raw LZ4 block, as Arrow
/// C++ and arrow-rs read it. A raw block that fails is an error.
fn decodeLz4Hadoop(src: []const u8, dst: []u8) Error!void {
    decodeLz4Frames(src, dst) catch return decodeLz4Block(src, dst);
}

/// Decodes Hadoop frames: a big-endian u32 output size, a big-endian u32 block
/// size, and one LZ4 block. Each block decodes alone, so its matches stay
/// inside its own frame.
fn decodeLz4Frames(src: []const u8, dst: []u8) Error!void {
    var ip: usize = 0;
    var op: usize = 0;
    while (ip < src.len) {
        if (src.len - ip < 8) return error.CorruptCompressedData;
        const output_len = std.mem.readInt(u32, src[ip..][0..4], .big);
        const block_len = std.mem.readInt(u32, src[ip + 4 ..][0..4], .big);
        ip += 8;
        if (block_len > src.len - ip or output_len > dst.len - op) return error.CorruptCompressedData;
        try decodeLz4Block(src[ip..][0..block_len], dst[op..][0..output_len]);
        ip += block_len;
        op += output_len;
    }
    if (op != dst.len) return error.DecompressedSizeMismatch;
}

test "[property] - [gzip]: validates independent members, checksums, and every truncation" {
    const member = [_]u8{ 0x1f, 0x8b, 0x08, 0, 0, 0, 0, 0, 2, 0xff, 0x4b, 0x4c, 0x4a, 0x4e, 4, 0x23, 0, 0x18, 0x48, 0x2d, 0x46, 9, 0, 0, 0 };
    var scratch: Scratch = .{};
    defer scratch.deinit(std.testing.allocator);
    var output: [18]u8 = undefined;
    try decodeGzip(&scratch, &member, output[0..9]);
    try std.testing.expectEqualStrings("abcabcabc", output[0..9]);
    try decodeGzip(&scratch, &(member ++ member), &output);
    try std.testing.expectEqualStrings("abcabcabcabcabcabc", &output);
    for (0..member.len) |end| try std.testing.expectError(error.CorruptCompressedData, decodeGzip(&scratch, member[0..end], output[0..9]));
    var corrupt = member;
    corrupt[17] ^= 1;
    try std.testing.expectError(error.CorruptCompressedData, decodeGzip(&scratch, &corrupt, output[0..9]));
    try std.testing.expectError(error.DecompressedSizeMismatch, decodeGzip(&scratch, &member, output[0..8]));
    try std.testing.expectError(error.DecompressedSizeMismatch, decodeGzip(&scratch, &(member ++ member), output[0..17]));
    try std.testing.expectError(error.CorruptCompressedData, decodeGzip(&scratch, &(member ++ [_]u8{0}), output[0..9]));
}

/// Hands out `bytes` in pieces of `size` bytes, and fails after `available` of them.
const TestPieces = struct {
    bytes: []const u8,
    size: usize,
    available: usize,
    /// Each piece is a copy that the next call overwrites, as a file's pieces are.
    buffer: [128]u8 = undefined,
    pos: usize = 0,

    fn next(context: *anyopaque, length: *usize) callconv(.c) ?[*]const u8 {
        const pieces: *TestPieces = @ptrCast(@alignCast(context));
        const count = @min(pieces.size, pieces.bytes.len - pieces.pos);
        if (pieces.pos + count > pieces.available) return null;
        @memset(&pieces.buffer, 0xaa);
        @memcpy(pieces.buffer[0..count], pieces.bytes[pieces.pos..][0..count]);
        pieces.pos += count;
        length.* = count;
        return &pieces.buffer;
    }

    fn decode(pieces: *TestPieces, dst: []u8) Error!void {
        pieces.pos = 0;
        return decompressPieces(.snappy, .{ .context = pieces, .next = next, .len = pieces.bytes.len }, dst);
    }
};

test "[property] - [snappy pieces]: a block decodes the same however it is cut" {
    const gpa = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    // Long literals between runs that repeat, so tags, lengths, and literals all cross pieces.
    var raw: [3000]u8 = undefined;
    for (&raw, 0..) |*byte, i| byte.* = if (i % 600 < 250) prng.random().int(u8) else @intCast(i % 11);
    const block = try gpa.alloc(u8, Encoder.maxCompressedSize(.snappy, raw.len));
    defer gpa.free(block);
    var encoder: Encoder = .{};
    defer encoder.deinit();
    const bytes = block[0..try encoder.compress(.{ .codec = .snappy }, &raw, block)];
    var out: [raw.len + 1]u8 = undefined;
    for (5..129) |size| {
        var pieces: TestPieces = .{ .bytes = bytes, .size = size, .available = bytes.len };
        @memset(&out, 0);
        try pieces.decode(out[0..raw.len]);
        try std.testing.expectEqualSlices(u8, &raw, out[0..raw.len]);
        try std.testing.expectError(error.DecompressedSizeMismatch, pieces.decode(&out));
        try std.testing.expectError(error.DecompressedSizeMismatch, pieces.decode(out[0 .. raw.len - 1]));
        // A piece that cannot be read, the first one included.
        for ([_]usize{ 0, bytes.len / 2, bytes.len - 1 }) |available| {
            pieces.available = available;
            try std.testing.expectError(error.CorruptCompressedData, pieces.decode(out[0..raw.len]));
        }
    }
}

test "[unit] - [encoder]: round-trips pages of every writable codec through the decoders" {
    var scratch: Scratch = .{};
    defer scratch.deinit(std.testing.allocator);
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var raw: [70_000]u8 = undefined;
    for (&raw, 0..) |*byte, i| byte.* = if (i % 7 == 0) random.int(u8) else @intCast(i % 13);
    var out: [70_000]u8 = undefined;
    var encoder: Encoder = .{};
    defer encoder.deinit();
    for ([_]metadata.Codec{ .gzip, .zstd, .snappy, .lz4, .lz4_raw, .brotli }) |codec| {
        const packed_bytes = try std.testing.allocator.alloc(u8, Encoder.maxCompressedSize(codec, raw.len));
        defer std.testing.allocator.free(packed_bytes);
        const len = try encoder.compress(.{ .codec = codec }, &raw, packed_bytes);
        try decompress(&scratch, codec, packed_bytes[0..len], &out);
        try std.testing.expectEqualSlices(u8, &raw, &out);
        // The same encoder handles a later, shorter page.
        const again = try encoder.compress(.{ .codec = codec }, raw[0..9_000], packed_bytes);
        try decompress(&scratch, codec, packed_bytes[0..again], out[0..9_000]);
        try std.testing.expectEqualSlices(u8, raw[0..9_000], out[0..9_000]);
        try std.testing.expectError(error.OutputTooSmall, encoder.compress(.{ .codec = codec }, &raw, packed_bytes[0..8]));
    }
}

test "[unit] - [encoder]: LZ4 pages are one Hadoop frame holding their sizes" {
    var scratch: Scratch = .{};
    defer scratch.deinit(std.testing.allocator);
    const text = "lz4 frame, lz4 frame, lz4 frame, lz4 frame";
    var encoder: Encoder = .{};
    defer encoder.deinit();
    const packed_bytes = try std.testing.allocator.alloc(u8, Encoder.maxCompressedSize(.lz4, text.len));
    defer std.testing.allocator.free(packed_bytes);
    const len = try encoder.compress(.{ .codec = .lz4 }, text, packed_bytes);
    try std.testing.expectEqual(@as(u32, text.len), std.mem.readInt(u32, packed_bytes[0..4], .big));
    try std.testing.expectEqual(@as(u32, @intCast(len - lz4_frame_header)), std.mem.readInt(u32, packed_bytes[4..8], .big));
    var out: [text.len]u8 = undefined;
    try decompress(&scratch, .lz4, packed_bytes[0..len], &out);
    try std.testing.expectEqualStrings(text, &out);
}

test "[unit] - [encoder]: keeps one zstd context and one gzip compressor across pages" {
    var packed_bytes: [2048]u8 = undefined;
    var encoder: Encoder = .{};
    defer encoder.deinit();
    _ = try encoder.compress(.{ .codec = .zstd }, "abcabcabcabc", &packed_bytes);
    _ = try encoder.compress(.{ .codec = .gzip }, "abcabcabcabc", &packed_bytes);
    const first = encoder;
    try std.testing.expect(first.zstd != null and first.gzip != null);
    // The context takes the level of each page.
    _ = try encoder.compress(.{ .codec = .zstd, .level = 7 }, "xyzxyzxyzxyz", &packed_bytes);
    _ = try encoder.compress(.{ .codec = .gzip }, "xyzxyzxyzxyz", &packed_bytes);
    try std.testing.expectEqual(first, encoder);
}

test "[edge] - [encoder]: every level bound of a codec decodes to its input" {
    var scratch: Scratch = .{};
    defer scratch.deinit(std.testing.allocator);
    var encoder: Encoder = .{};
    defer encoder.deinit();
    const text = comptime compat.repeatSlice("the quick brown fox jumps over the lazy dog ", 40);
    var out: [text.len]u8 = undefined;
    for ([_]struct { codec: metadata.Codec, levels: [2]i32 }{
        .{ .codec = .zstd, .levels = .{ 1, 22 } },
        .{ .codec = .brotli, .levels = .{ 0, 11 } },
    }) |case| {
        for (case.levels) |level| {
            const compression: Compression = .{ .codec = case.codec, .level = level };
            try compression.check();
            var packed_bytes: [text.len * 2]u8 = undefined;
            const len = try encoder.compress(compression, text, &packed_bytes);
            try decompress(&scratch, case.codec, packed_bytes[0..len], &out);
            try std.testing.expectEqualStrings(text, &out);
        }
        for ([_]i32{ case.levels[0] - 1, case.levels[1] + 1 }) |level| {
            try std.testing.expectError(error.LevelOutOfRange, (Compression{ .codec = case.codec, .level = level }).check());
        }
    }
    for ([_]metadata.Codec{ .uncompressed, .snappy, .gzip, .lz4, .lz4_raw }) |codec| {
        try (Compression{ .codec = codec }).check();
        try std.testing.expectError(error.UnsupportedCompression, (Compression{ .codec = codec, .level = 1 }).check());
    }
    try std.testing.expectError(error.UnsupportedCompression, (Compression{ .codec = .lzo }).check());
}

test "[unit] - [snappy]: decodes literals and every copy tag" {
    var out: [65]u8 = undefined;
    try decodeSnappy(&.{0}, out[0..0]);
    try decodeSnappy(&.{ 9, 8, 'a', 'b', 'c', 9, 3 }, out[0..9]);
    try std.testing.expectEqualStrings("abcabcabc", out[0..9]);
    try decodeSnappy(&.{ 65, 0, 'x', 254, 1, 0 }, &out);
    try std.testing.expectEqualStrings(&@as([65]u8, @splat('x')), &out);
    try decodeSnappy(&.{ 6, 8, 'a', 'b', 'c', 11, 3, 0, 0, 0 }, out[0..6]);
    try std.testing.expectEqualStrings("abcabc", out[0..6]);

    for (1..5) |width| {
        var encoded: [70]u8 = @splat(0);
        encoded[0] = 64;
        encoded[1] = @intCast((59 + width) << 2);
        encoded[2] = 63;
        @memset(encoded[2 + width ..][0..64], 'y');
        try decodeSnappy(encoded[0 .. 2 + width + 64], out[0..64]);
        try std.testing.expectEqualStrings(&@as([64]u8, @splat('y')), out[0..64]);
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
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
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
    try decodeZstd(&scratch, &(raw ++ raw), &output);
    try std.testing.expectEqualStrings("abcabc", &output);
    for (0..raw.len) |end| try std.testing.expectError(error.CorruptCompressedData, decodeZstd(&scratch, raw[0..end], output[0..3]));
    var checked: [raw.len + 4]u8 = undefined;
    @memcpy(checked[0..raw.len], &raw);
    checked[4] |= 4;
    std.mem.writeInt(u32, checked[raw.len..], @truncate(std.hash.XxHash64.hash(0, "abc")), .little);
    try decodeZstd(&scratch, &checked, output[0..3]);
    checked[raw.len] ^= 1;
    try std.testing.expectError(error.CorruptCompressedData, decodeZstd(&scratch, &checked, output[0..3]));
    try std.testing.expectError(error.DecompressedSizeMismatch, decodeZstd(&scratch, &raw, output[0..2]));
    try std.testing.expectError(error.DecompressedSizeMismatch, decodeZstd(&scratch, &raw, &output));
}

test "[failure] - [zstd]: refuses a frame that names a dictionary" {
    // Frame header with a one-byte dictionary ID (7) and a single raw block "abc".
    const named = [_]u8{ 0x28, 0xb5, 0x2f, 0xfd, 0x21, 3, 7, 0x19, 0, 0, 'a', 'b', 'c' };
    var scratch: Scratch = .{};
    defer scratch.deinit(std.testing.allocator);
    var output: [3]u8 = undefined;
    try std.testing.expectError(error.UnsupportedCompression, decodeZstd(&scratch, &named, &output));
}

test "[unit] - [lz4]: decodes literal runs and length extensions" {
    var out: [270]u8 = undefined;
    try decodeLz4Block(&.{0x00}, out[0..0]);
    try decodeLz4Block(&.{ 0x30, 'a', 'b', 'c' }, out[0..3]);
    try std.testing.expectEqualStrings("abc", out[0..3]);

    // Token nibble 15 plus extension bytes 255 and 0 gives 270 literals.
    var block: [3 + 270]u8 = undefined;
    block[0..3].* = .{ 0xf0, 255, 0 };
    for (block[3..], 0..) |*byte, i| byte.* = @intCast(i % 251);
    try decodeLz4Block(&block, &out);
    try std.testing.expectEqualSlices(u8, block[3..], &out);
}

/// Final literals that satisfy the LZ4 end-of-block rule: a block ends with
/// at least five literals, and its last match starts at least 12 bytes
/// before the end.
const lz4_tail = "0123456789AB";

/// Decodes `sequences` (one LZ4 sequence with a match) followed by the
/// literal-only tail, and checks the output is `expected` then the tail.
fn expectLz4Match(sequence: []const u8, comptime expected: []const u8) !void {
    var block: [64]u8 = undefined;
    @memcpy(block[0..sequence.len], sequence);
    var pos = sequence.len;
    appendLz4Sequence(&block, &pos, lz4_tail, 0, 0);
    var out: [expected.len + lz4_tail.len]u8 = undefined;
    try decodeLz4Block(block[0..pos], &out);
    try std.testing.expectEqualStrings(expected ++ lz4_tail, &out);
}

test "[unit] - [lz4]: repeats the previous byte for an offset of one" {
    try expectLz4Match(&.{ 0x16, 'a', 0x01, 0x00 }, "aaaaaaaaaaa");
}

test "[unit] - [lz4]: copies overlapping matches from their own output" {
    try expectLz4Match(&.{ 0x24, 'a', 'b', 0x02, 0x00 }, "ababababab");
}

test "[edge] - [lz4]: accepts the four-byte minimum match" {
    try expectLz4Match(&.{ 0x10, 'x', 0x01, 0x00 }, "xxxxx");
}

test "[failure] - [lz4]: rejects a block that ends with a match or too few literals" {
    var out: [11]u8 = undefined;
    // A match as the last sequence.
    try std.testing.expectError(error.CorruptCompressedData, decodeLz4Block(&.{ 0x16, 'a', 0x01, 0x00, 0x00 }, &out));
    // A final literal run of three bytes right after a match.
    try std.testing.expectError(error.CorruptCompressedData, decodeLz4Block(&.{ 0x40, 'a', 'b', 'c', 'd', 0x04, 0x00, 0x30, 'x', 'y', 'z' }, &out));
}

test "[property] - [lz4]: blocks compressed by liblz4 decode to their input" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var input: [4096]u8 = undefined;
    var block: [4096 + 4096 / 255 + 16]u8 = undefined;
    var out: [4096]u8 = undefined;
    for (0..200) |_| {
        const len = random.uintAtMost(usize, input.len);
        // Few distinct bytes, so the compressor emits matches.
        for (input[0..len]) |*byte| byte.* = 'a' + random.uintLessThan(u8, 4);
        const size = c.LZ4_compress_default(&input, &block, @intCast(len), block.len);
        try std.testing.expect(size > 0);
        try decodeLz4Block(block[0..@intCast(size)], out[0..len]);
        try std.testing.expectEqualSlices(u8, input[0..len], out[0..len]);
    }
}

test "[property] - [lz4]: every offset and match length copies the periodic pattern" {
    var expected: [64 + 131 + lz4_tail.len]u8 = undefined;
    var out: [64 + 131 + lz4_tail.len]u8 = undefined;
    var block: [256]u8 = undefined;
    for (1..65) |offset| {
        for (4..132) |len| {
            const total = offset + len;
            for (0..offset) |i| expected[i] = @intCast((i * 37 + 11) % 251);
            for (offset..total) |k| expected[k] = expected[k - offset];
            var pos: usize = 0;
            appendLz4Sequence(&block, &pos, expected[0..offset], offset, len);
            appendLz4Sequence(&block, &pos, lz4_tail, 0, 0);
            @memcpy(expected[total..][0..lz4_tail.len], lz4_tail);
            try decodeLz4Block(block[0..pos], out[0 .. total + lz4_tail.len]);
            try std.testing.expectEqualSlices(u8, expected[0 .. total + lz4_tail.len], out[0 .. total + lz4_tail.len]);
        }
    }
}

test "[property] - [lz4]: generated sequences decode to their expansion" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var block: [8192]u8 = undefined;
    var expected: [8192]u8 = undefined;
    var out: [8192]u8 = undefined;
    var literals: [300]u8 = undefined;
    for (0..300) |_| {
        var pos: usize = 0;
        var produced: usize = 0;
        for (0..random.uintAtMost(usize, 6)) |_| {
            // A match needs at least one byte before it.
            const literal_len = 1 + random.uintAtMost(usize, 299);
            random.bytes(literals[0..literal_len]);
            @memcpy(expected[produced..][0..literal_len], literals[0..literal_len]);
            produced += literal_len;

            const offset = 1 + random.uintLessThan(usize, produced);
            const match_len = 4 + random.uintAtMost(usize, 300);
            appendLz4Sequence(&block, &pos, literals[0..literal_len], offset, match_len);
            for (0..match_len) |i| expected[produced + i] = expected[produced + i - offset];
            produced += match_len;
        }
        // The block ends with at least 12 literals, as the format requires.
        const tail_len = 12 + random.uintAtMost(usize, 12);
        random.bytes(literals[0..tail_len]);
        appendLz4Sequence(&block, &pos, literals[0..tail_len], 0, 0);
        @memcpy(expected[produced..][0..tail_len], literals[0..tail_len]);
        produced += tail_len;

        try decodeLz4Block(block[0..pos], out[0..produced]);
        try std.testing.expectEqualSlices(u8, expected[0..produced], out[0..produced]);
    }
}

test "[failure] - [lz4]: rejects zero and out-of-block offsets" {
    var out: [5]u8 = undefined;
    try std.testing.expectError(error.CorruptCompressedData, decodeLz4Block(&.{ 0x10, 'x', 0x00, 0x00, 0x00 }, &out));
    try std.testing.expectError(error.CorruptCompressedData, decodeLz4Block(&.{ 0x10, 'x', 0x02, 0x00, 0x00 }, &out));
}

test "[failure] - [lz4]: rejects truncated tokens, literals, offsets, and lengths" {
    var out: [11]u8 = undefined;
    for ([_][]const u8{
        &.{},
        &.{ 0x30, 'a' },
        &.{ 0xf0, 255 },
        &.{ 0x10, 'x', 0x01 },
        &.{ 0x40, 'a', 'b', 'c', 'd', 0x04 },
        &.{ 0x40, 'a', 'b', 'c', 'd', 0x04, 0x00 },
        &.{ 0x1f, 'x', 0x01, 0x00 },
    }) |bytes| try std.testing.expectError(error.CorruptCompressedData, decodeLz4Block(bytes, &out));
}

test "[failure] - [lz4]: rejects output past the declared size and short output" {
    // Output that would pass the declared size is malformed for its page.
    var out: [4]u8 = undefined;
    try std.testing.expectError(error.CorruptCompressedData, decodeLz4Block(&.{ 0x50, 'a', 'b', 'c', 'd', 'e' }, &out));
    var block: [3 + 270]u8 = undefined;
    block[0..3].* = .{ 0xf0, 255, 0 };
    @memset(block[3..], 'q');
    var short: [269]u8 = undefined;
    try std.testing.expectError(error.CorruptCompressedData, decodeLz4Block(&block, &short));
    // Output shorter than the declared size.
    try std.testing.expectError(error.DecompressedSizeMismatch, decodeLz4Block(&.{ 0x30, 'a', 'b', 'c' }, &out));
}

test "[property] - [lz4]: bounded arbitrary input never writes outside output" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var input: [64]u8 = undefined;
    var guarded: [80]u8 = undefined;
    for (0..4000) |_| {
        random.bytes(&input);
        const used = random.uintAtMost(usize, input.len);
        const len = random.uintAtMost(usize, 64);
        inline for (.{ decodeLz4Block, decodeLz4Hadoop }) |decode| {
            @memset(&guarded, 0xa5);
            decode(input[0..used], guarded[1..][0..len]) catch |err| {
                try std.testing.expect(err == error.CorruptCompressedData or err == error.DecompressedSizeMismatch);
            };
            try std.testing.expectEqual(@as(u8, 0xa5), guarded[0]);
            for (guarded[len + 1 ..]) |byte| try std.testing.expectEqual(@as(u8, 0xa5), byte);
        }
    }
}

test "[unit] - [lz4]: reads every Hadoop frame of a page" {
    const page = [_]u8{ 0, 0, 0, 3, 0, 0, 0, 4, 0x30, 'a', 'b', 'c' } ++
        [_]u8{ 0, 0, 0, 2, 0, 0, 0, 3, 0x20, 'd', 'e' } ++
        [_]u8{ 0, 0, 0, 5, 0, 0, 0, 6, 0x50, 'f', 'g', 'h', 'i', 'j' };
    var out: [10]u8 = undefined;
    try decodeLz4Hadoop(&page, &out);
    try std.testing.expectEqualStrings("abcdefghij", &out);
}

test "[edge] - [lz4]: treats an empty Hadoop page as zero frames" {
    var out: [0]u8 = undefined;
    try decodeLz4Hadoop(&.{}, &out);
}

test "[unit] - [lz4]: falls back to one raw block when frames do not fit" {
    var out: [12]u8 = undefined;
    const raw = [_]u8{0xc0} ++ "hello world!".*;
    try decodeLz4Hadoop(&raw, &out);
    try std.testing.expectEqualStrings("hello world!", &out);

    // Shorter than one frame header, so no frame can be read.
    var short: [2]u8 = undefined;
    try decodeLz4Hadoop(&.{ 0x20, 'a', 'b' }, &short);
    try std.testing.expectEqualStrings("ab", &short);
}

test "[failure] - [lz4]: rejects frames that overrun, underrun, or reach a previous frame" {
    var out: [8]u8 = undefined;
    // A block length past the page end.
    try std.testing.expectError(error.CorruptCompressedData, decodeLz4Hadoop(&.{ 0, 0, 0, 3, 0, 0, 0, 9, 0x30, 'a', 'b', 'c' }, out[0..3]));
    // Bytes after the last frame.
    try std.testing.expectError(error.CorruptCompressedData, decodeLz4Hadoop(&.{ 0, 0, 0, 3, 0, 0, 0, 4, 0x30, 'a', 'b', 'c', 0x00 }, out[0..3]));
    // Frames that decode to less than the declared size.
    try std.testing.expectError(error.CorruptCompressedData, decodeLz4Hadoop(&.{ 0, 0, 0, 3, 0, 0, 0, 4, 0x30, 'a', 'b', 'c' }, out[0..4]));
    // The second frame's match reaches back past its own first byte.
    try std.testing.expectError(error.CorruptCompressedData, decodeLz4Hadoop(&.{
        0,    0, 0, 3, 0, 0, 0, 4, 0x30, 'a', 'b',  'c',
        0,    0, 0, 5, 0, 0, 0, 5, 0x10, 'x', 0x02, 0x00,
        0x00,
    }, out[0..8]));
}

/// Writes the extension bytes for `length` at `buf[pos.*..]` and returns the
/// token nibble that announces them.
fn putLz4Length(buf: []u8, pos: *usize, length: usize) u8 {
    if (length < 15) return @intCast(length);
    var rest = length - 15;
    while (rest >= 255) : (rest -= 255) {
        buf[pos.*] = 255;
        pos.* += 1;
    }
    buf[pos.*] = @intCast(rest);
    pos.* += 1;
    return 15;
}

/// Writes one LZ4 sequence at `buf[pos.*..]`: the literals, then a match of
/// `match_len` bytes at `offset`. A `match_len` of 0 writes the final,
/// literal-only sequence.
fn appendLz4Sequence(buf: []u8, pos: *usize, literals: []const u8, offset: usize, match_len: usize) void {
    const token_at = pos.*;
    pos.* += 1;
    const literal_nibble = putLz4Length(buf, pos, literals.len);
    @memcpy(buf[pos.*..][0..literals.len], literals);
    pos.* += literals.len;
    var match_nibble: u8 = 0;
    if (match_len != 0) {
        std.mem.writeInt(u16, buf[pos.*..][0..2], @intCast(offset), .little);
        pos.* += 2;
        match_nibble = putLz4Length(buf, pos, match_len - 4);
    }
    buf[token_at] = (literal_nibble << 4) | match_nibble;
}
