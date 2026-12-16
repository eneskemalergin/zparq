//! The codecs of pages, their checksum, and the C libraries behind both.
//!
//! `decompress` takes an output buffer whose length is the page's declared
//! uncompressed size. A codec that produces a different length returns
//! `error.DecompressedSizeMismatch`; malformed input returns
//! `error.CorruptCompressedData`. Codec state that outlives one page, such
//! as a decoder window, lives in `Scratch` and is reused across pages. An
//! `Encoder` compresses the pages that the writer makes.
//!
//! Snappy is in `snappy.zig`. libzstd, libdeflate, liblz4, and Brotli's two
//! libraries, which build.zig links, do the rest, and allocate their state
//! themselves. libdeflate picks the fastest instructions of the processor when
//! it runs, for CRC-32 (IEEE 802.3, reflected) too.

const std = @import("std");

const compat = @import("compat.zig");
const metadata = @import("metadata.zig");
const snappy = @import("snappy.zig");

const Error = error{
    UnsupportedCompression,
    DecompressedSizeMismatch,
    CorruptCompressedData,
    OutOfMemory,
};

/// Decoder state reused across pages. Owned by the reader's decode scratch.
pub const Scratch = struct {
    /// libzstd decompression context, created on the first zstd page. Its
    /// window and tables are allocated by libzstd, outside `allocator`.
    zstd_context: ?*ZstdContext = null,
    /// libdeflate decompressor, created on the first gzip page. Its tables are
    /// allocated by libdeflate, outside `allocator`.
    gzip: ?*Decompressor = null,
    pub fn deinit(scratch: *Scratch, allocator: std.mem.Allocator) void {
        _ = allocator;
        if (scratch.zstd_context) |context| _ = ZSTD_freeDCtx(context);
        if (scratch.gzip) |decompressor| libdeflate_free_decompressor(decompressor);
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
        .snappy => try snappy.decode(src, dst),
        .gzip => try decodeGzip(scratch, src, dst),
        .zstd => try decodeZstd(scratch, src, dst),
        .lz4 => try decodeLz4Hadoop(src, dst),
        .lz4_raw => try decodeLz4Block(src, dst),
        .brotli => try decodeBrotli(src, dst),
        else => return error.UnsupportedCompression,
    }
}

/// The stored bytes of a page that are read as they are decoded, in pieces.
pub const Pieces = struct {
    context: *anyopaque,
    /// Returns the last `unread` bytes of the piece before, and those that follow them, or null
    /// when they cannot be read. A piece stays valid until the next call. It holds more than
    /// `snappy.Decoder.ahead` bytes, unless the page ends with it.
    next: *const fn (context: *anyopaque, unread: usize) ?[]const u8,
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
    var decoder: snappy.Decoder = .{};
    var piece = pieces.next(pieces.context, 0) orelse return error.CorruptCompressedData;
    var left = pieces.len - piece.len;
    const head = snappy.header(piece) orelse return error.CorruptCompressedData;
    if (head.size != dst.len) return error.DecompressedSizeMismatch;
    piece = piece[head.first..];
    var at: usize = 0;
    while (true) {
        const part = decoder.decode(piece, left == 0, dst, at);
        at = part.end;
        // A piece that stops early for another reason than its end is not followed by a good one.
        if (part.bad_copy or part.read > piece.len) return error.CorruptCompressedData;
        const unread = piece.len - part.read;
        if (left == 0) {
            if (unread > 0 or at != dst.len or !decoder.isDone()) return error.CorruptCompressedData;
            return;
        }
        if (unread >= snappy.Decoder.ahead) return error.CorruptCompressedData;
        piece = pieces.next(pieces.context, unread) orelse return error.CorruptCompressedData;
        left -= piece.len - unread;
    }
}

fn decodeZstd(scratch: *Scratch, src: []const u8, dst: []u8) Error!void {
    if (src.len == 0) return error.CorruptCompressedData;
    const context = scratch.zstd_context orelse blk: {
        const created = ZSTD_createDCtx() orelse return error.OutOfMemory;
        scratch.zstd_context = created;
        break :blk created;
    };
    // Decodes every frame of `src`, skipping skippable frames, into `dst`.
    const written = ZSTD_decompressDCtx(context, dst.ptr, dst.len, src.ptr, src.len);
    if (ZSTD_isError(written) != 0) return switch (ZSTD_getErrorCode(written)) {
        zstd_error_dst_size_too_small => error.DecompressedSizeMismatch,
        zstd_error_dictionary_wrong => error.UnsupportedCompression,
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
        const created = libdeflate_alloc_decompressor() orelse return error.OutOfMemory;
        scratch.gzip = created;
        break :blk created;
    };
    var used: usize = 0;
    var written: usize = 0;
    while (used < src.len) {
        var consumed: usize = 0;
        var produced: usize = 0;
        const result = libdeflate_gzip_decompress_ex(decompressor, src.ptr + used, src.len - used, dst.ptr + written, dst.len - written, &consumed, &produced);
        switch (result) {
            libdeflate_success => {},
            libdeflate_insufficient_space => return error.DecompressedSizeMismatch,
            else => return error.CorruptCompressedData,
        }
        used += consumed;
        written += produced;
    }
    if (written != dst.len) return error.DecompressedSizeMismatch;
}

/// Zstd level used when the writer sets none.
const default_zstd_level = 3;
/// Brotli quality used when the writer sets none.
const default_brotli_quality = 4;

/// The level options of a codec: the accepted range and the default.
const LevelRange = struct { min: i32, max: i32, default: i32 };

/// The level range of a codec that takes a level, or null when it takes none.
fn levelRange(codec: metadata.Codec) ?LevelRange {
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

    /// Fails with `UnsupportedCompression` for a codec that is not written, and with
    /// `InvalidOptions` for a level that the codec does not take.
    pub fn check(compression: Compression) error{ UnsupportedCompression, InvalidOptions }!void {
        if (!isSupported(compression.codec)) return error.UnsupportedCompression;
        const level = compression.level orelse return;
        const range = levelRange(compression.codec) orelse return error.InvalidOptions;
        if (level < range.min or level > range.max) return error.InvalidOptions;
    }
};

const EncodeError = error{ OutOfMemory, OutputTooSmall, CompressionFailed, UnsupportedCompression };

/// Compresses pages, one at a time. Compressor state that the library keeps
/// between calls is created on the codec's first page and reused: the gzip
/// compressor (libdeflate level 1) and the Zstd context, which takes any level.
/// `init` allocates the table of the Snappy encoder, and `deinit` frees all three.
/// LZ4_RAW and LZ4 calls are stateless, and Brotli's one-shot call creates its
/// state for each page.
pub const Encoder = struct {
    gzip: ?*Compressor = null,
    zstd: ?*ZstdCompressor = null,
    /// Null in an encoder that gets no Snappy page.
    table: ?*snappy.Encoder = null,

    /// `with_snappy` tells whether a page may be compressed with Snappy.
    pub fn init(allocator: std.mem.Allocator, with_snappy: bool) error{OutOfMemory}!Encoder {
        return .{ .table = if (with_snappy) try allocator.create(snappy.Encoder) else null };
    }

    pub fn deinit(encoder: *Encoder, allocator: std.mem.Allocator) void {
        if (encoder.table) |table| allocator.destroy(table);
        if (encoder.gzip) |compressor| libdeflate_free_compressor(compressor);
        if (encoder.zstd) |context| _ = ZSTD_freeCCtx(context);
        encoder.* = undefined;
    }

    /// An upper bound on the compressed size of `len` bytes, so the caller can
    /// reserve the output before compressing. Zero when the codec cannot encode.
    pub fn maxCompressedSize(codec: metadata.Codec, len: usize) usize {
        return switch (codec) {
            .gzip => len + len / 8 + 1024,
            .zstd => ZSTD_compressBound(len),
            .snappy => snappy.maxEncodedSize(len),
            .lz4_raw => lz4BlockBound(len),
            .lz4 => blk: {
                const block = lz4BlockBound(len);
                break :blk if (block == 0) 0 else lz4_frame_header + block;
            },
            .brotli => brotliBound(len),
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
                    const created = libdeflate_alloc_compressor(1) orelse return error.OutOfMemory;
                    encoder.gzip = created;
                    break :blk created;
                };
                const size = libdeflate_gzip_compress(compressor, src.ptr, src.len, dst.ptr, dst.len);
                if (size == 0) return error.OutputTooSmall;
                return size;
            },
            .zstd => {
                const context = encoder.zstd orelse blk: {
                    const created = ZSTD_createCCtx() orelse return error.OutOfMemory;
                    encoder.zstd = created;
                    break :blk created;
                };
                const level: c_int = @intCast(compression.level orelse default_zstd_level);
                const size = ZSTD_compressCCtx(context, dst.ptr, dst.len, src.ptr, src.len, level);
                if (ZSTD_isError(size) != 0) return switch (ZSTD_getErrorCode(size)) {
                    zstd_error_dst_size_too_small => error.OutputTooSmall,
                    else => error.CompressionFailed,
                };
                return size;
            },
            .snappy => {
                if (src.len > std.math.maxInt(u32)) return error.CompressionFailed;
                return encoder.table.?.encode(src, dst);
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
            .brotli => return compressBrotli(src, dst, compression.level orelse default_brotli_quality),
            else => return error.UnsupportedCompression,
        }
    }
};

/// The size of one Hadoop LZ4 frame's header: the input size and the block size,
/// each a big-endian u32.
const lz4_frame_header = 8;

/// An upper bound on the LZ4 block of `len` input bytes, or 0 when it has none.
fn lz4BlockBound(len: usize) usize {
    const size = std.math.cast(c_int, len) orelse return 0;
    const bound = LZ4_compressBound(size);
    return if (bound <= 0) 0 else @intCast(bound);
}

/// Writes `src` as one LZ4 block into `dst`, and returns its length.
fn compressLz4Block(src: []const u8, dst: []u8) EncodeError!usize {
    const input = std.math.cast(c_int, src.len) orelse return error.CompressionFailed;
    const capacity = std.math.cast(c_int, dst.len) orelse return error.OutputTooSmall;
    const size = LZ4_compress_default(src.ptr, dst.ptr, input, capacity);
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
    const written = LZ4_decompress_safe(src.ptr, dst.ptr, size, capacity);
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

// --- Brotli ---

/// The window and mode the writer encodes with: the library default window and
/// the generic (not text or font) model.
const brotli_window = 22;
const brotli_mode_generic = 0;

/// An upper bound on the stream for `len` input bytes, or zero when `len` is too large.
fn brotliBound(len: usize) usize {
    return BrotliEncoderMaxCompressedSize(len);
}

/// Writes one Brotli stream of `src` at `quality` into `dst` and returns its
/// length. `dst` must hold `brotliBound(src.len)` bytes.
fn compressBrotli(src: []const u8, dst: []u8, quality: i32) EncodeError!usize {
    var size = dst.len;
    if (BrotliEncoderCompress(quality, brotli_window, brotli_mode_generic, src.len, src.ptr, &size, dst.ptr) == 0) return error.CompressionFailed;
    return size;
}

/// Decodes one Brotli stream into `dst`, which must hold exactly the page's
/// uncompressed size.
fn decodeBrotli(src: []const u8, dst: []u8) Error!void {
    if (src.len == 0) return error.CorruptCompressedData;
    const state = BrotliDecoderCreateInstance(null, null, null) orelse return error.OutOfMemory;
    defer BrotliDecoderDestroyInstance(state);
    var next_in: ?[*]const u8 = src.ptr;
    var available_in: usize = src.len;
    var written: usize = 0;
    // Once `dst` is full, a one-byte spare buffer tells extra output (a size
    // mismatch) apart from the end of the stream.
    var spare: [1]u8 = undefined;
    while (true) {
        const room = dst[written..];
        const out: []u8 = if (room.len > 0) room else &spare;
        var available_out: usize = out.len;
        var next_out: ?[*]u8 = out.ptr;
        const result = BrotliDecoderDecompressStream(state, &available_in, &next_in, &available_out, &next_out, null);
        const produced = out.len - available_out;
        if (room.len > 0) {
            written += produced;
        } else if (produced > 0) {
            return error.DecompressedSizeMismatch;
        }
        switch (result) {
            brotli_success => break,
            brotli_needs_more_output => if (room.len == 0 and produced == 0) return error.CorruptCompressedData,
            brotli_needs_more_input, brotli_error => return error.CorruptCompressedData,
            else => return error.CorruptCompressedData,
        }
    }
    if (available_in != 0) return error.CorruptCompressedData;
    if (written != dst.len) return error.DecompressedSizeMismatch;
}

// --- Checksums ---

/// The checksum of no bytes, from which `updateCrc32` starts.
pub const crc32_of_nothing: u32 = 0;

/// The checksum of `bytes`: the same value as `std.hash.Crc32.hash`.
pub fn crc32(bytes: []const u8) u32 {
    return updateCrc32(crc32_of_nothing, bytes);
}

/// The checksum of the bytes behind `checksum` followed by `bytes`. Folding a value
/// in pieces gives the checksum of its whole.
pub fn updateCrc32(checksum: u32, bytes: []const u8) u32 {
    return libdeflate_crc32(checksum, bytes.ptr, bytes.len);
}

// --- The C libraries ---

// Zstd frames are decoded by libzstd; gzip members are inflated and deflated
// by libdeflate, which also computes the CRC-32 of pages.
const ZstdContext = opaque {};
extern fn ZSTD_createDCtx() ?*ZstdContext;
extern fn ZSTD_freeDCtx(context: *ZstdContext) usize;
extern fn ZSTD_decompressDCtx(context: *ZstdContext, dst: [*]u8, capacity: usize, src: [*]const u8, size: usize) usize;
pub extern fn ZSTD_isError(code: usize) c_uint;
extern fn ZSTD_getErrorCode(code: usize) c_int;
const zstd_error_dictionary_wrong = 32;
const zstd_error_dst_size_too_small = 70;

const Decompressor = opaque {};
const Compressor = opaque {};
const ZstdCompressor = opaque {};
extern fn ZSTD_createCCtx() ?*ZstdCompressor;
extern fn ZSTD_freeCCtx(context: *ZstdCompressor) usize;
extern fn ZSTD_compressCCtx(context: *ZstdCompressor, dst: [*]u8, dst_capacity: usize, src: [*]const u8, src_size: usize, level: c_int) usize;
pub extern fn ZSTD_compressBound(src_size: usize) usize;
extern fn libdeflate_alloc_decompressor() ?*Decompressor;
extern fn libdeflate_free_decompressor(decompressor: *Decompressor) void;
extern fn libdeflate_gzip_decompress_ex(
    decompressor: *Decompressor,
    in: [*]const u8,
    in_nbytes: usize,
    out: [*]u8,
    out_nbytes_avail: usize,
    actual_in_nbytes_ret: *usize,
    actual_out_nbytes_ret: *usize,
) c_int;
extern fn libdeflate_alloc_compressor(level: c_int) ?*Compressor;
extern fn libdeflate_free_compressor(compressor: *Compressor) void;
extern fn libdeflate_gzip_compress(compressor: *Compressor, in: [*]const u8, in_nbytes: usize, out: [*]u8, out_nbytes_avail: usize) usize;
extern fn libdeflate_crc32(crc: u32, buffer: [*]const u8, len: usize) u32;
const libdeflate_success = 0;
const libdeflate_insufficient_space = 3;

// LZ4 blocks are decoded by liblz4.
extern fn LZ4_decompress_safe(src: [*]const u8, dst: [*]u8, compressed_size: c_int, dst_capacity: c_int) c_int;
extern fn LZ4_compress_default(src: [*]const u8, dst: [*]u8, src_size: c_int, dst_capacity: c_int) c_int;
extern fn LZ4_compressBound(input_size: c_int) c_int;

// Brotli streams are decoded by libbrotlidec.
const BrotliState = opaque {};
extern fn BrotliDecoderCreateInstance(alloc: ?*anyopaque, free: ?*anyopaque, opaque_data: ?*anyopaque) ?*BrotliState;
extern fn BrotliDecoderDestroyInstance(state: *BrotliState) void;
extern fn BrotliDecoderDecompressStream(
    state: *BrotliState,
    available_in: *usize,
    next_in: *?[*]const u8,
    available_out: *usize,
    next_out: *?[*]u8,
    total_out: ?*usize,
) c_int;
const brotli_error = 0;
const brotli_success = 1;
const brotli_needs_more_input = 2;
const brotli_needs_more_output = 3;

// Brotli streams are encoded by libbrotlienc.
extern fn BrotliEncoderCompress(quality: c_int, lgwin: c_int, mode: c_int, input_size: usize, input: [*]const u8, encoded_size: *usize, encoded: [*]u8) c_int;
extern fn BrotliEncoderMaxCompressedSize(input_size: usize) usize;

// LZ4 frames and one-shot Zstandard calls compress Arrow IPC bodies.
pub extern fn ZSTD_compress(dst: [*]u8, dst_capacity: usize, src: [*]const u8, src_size: usize, level: c_int) usize;
pub extern fn ZSTD_decompress(dst: [*]u8, dst_capacity: usize, src: [*]const u8, compressed_size: usize) usize;
pub extern fn LZ4F_compressFrame(dst: [*]u8, dst_capacity: usize, src: [*]const u8, src_size: usize, preferences: ?*const anyopaque) usize;
pub extern fn LZ4F_compressFrameBound(src_size: usize, preferences: ?*const anyopaque) usize;
pub extern fn LZ4F_createDecompressionContext(context: *?*anyopaque, version: c_uint) usize;
pub extern fn LZ4F_freeDecompressionContext(context: ?*anyopaque) usize;
pub extern fn LZ4F_decompress(context: ?*anyopaque, dst: [*]u8, dst_size: *usize, src: [*]const u8, src_size: *usize, options: ?*const anyopaque) usize;
pub extern fn LZ4F_isError(code: usize) c_uint;

/// The LZ4 frame API version the library's headers name: LZ4F_VERSION.
pub const lz4f_version = 100;

// --- Tests ---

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
    buffer: [2 * snappy.Decoder.ahead]u8 = undefined,
    pos: usize = 0,

    fn next(context: *anyopaque, unread: usize) ?[]const u8 {
        const pieces: *TestPieces = @ptrCast(@alignCast(context));
        pieces.pos -= unread;
        const count = @min(pieces.size, pieces.bytes.len - pieces.pos);
        if (pieces.pos + count > pieces.available) return null;
        @memset(&pieces.buffer, 0xaa);
        @memcpy(pieces.buffer[0..count], pieces.bytes[pieces.pos..][0..count]);
        pieces.pos += count;
        return pieces.buffer[0..count];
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
    var encoder: Encoder = try .init(gpa, true);
    defer encoder.deinit(gpa);
    const bytes = block[0..try encoder.compress(.{ .codec = .snappy }, &raw, block)];
    var out: [raw.len + 1]u8 = undefined;
    for (snappy.Decoder.ahead + 1..2 * snappy.Decoder.ahead + 1) |size| {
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
    var encoder: Encoder = try .init(std.testing.allocator, true);
    defer encoder.deinit(std.testing.allocator);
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
    defer encoder.deinit(std.testing.allocator);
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
    defer encoder.deinit(std.testing.allocator);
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
    defer encoder.deinit(std.testing.allocator);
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
            try std.testing.expectError(error.InvalidOptions, (Compression{ .codec = case.codec, .level = level }).check());
        }
    }
    for ([_]metadata.Codec{ .uncompressed, .snappy, .gzip, .lz4, .lz4_raw }) |codec| {
        try (Compression{ .codec = codec }).check();
        try std.testing.expectError(error.InvalidOptions, (Compression{ .codec = codec, .level = 1 }).check());
    }
    try std.testing.expectError(error.UnsupportedCompression, (Compression{ .codec = .lzo }).check());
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
        const size = LZ4_compress_default(&input, &block, @intCast(len), block.len);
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

test "[unit] - [brotli]: decodes the empty stream" {
    var out: [0]u8 = undefined;
    try decodeBrotli(&.{6}, &out);
}

test "[unit] - [brotli]: decodes a stream of repeated bytes" {
    // PyArrow's Brotli compression of "ababab" (6 bytes).
    const stream = [_]u8{ 139, 2, 128, 97, 98, 97, 98, 97, 98, 3 };
    var out: [6]u8 = undefined;
    try decodeBrotli(&stream, &out);
    try std.testing.expectEqualStrings("ababab", &out);
}

test "[property] - [brotli]: every truncation of a valid stream is corrupt" {
    const stream = [_]u8{ 139, 2, 128, 97, 98, 97, 98, 97, 98, 3 };
    var out: [6]u8 = undefined;
    for (0..stream.len) |end| {
        try std.testing.expectError(error.CorruptCompressedData, decodeBrotli(stream[0..end], &out));
    }
}

test "[failure] - [brotli]: rejects an empty input and bytes after the stream" {
    var out: [6]u8 = undefined;
    try std.testing.expectError(error.CorruptCompressedData, decodeBrotli(&.{}, &out));
    const stream = [_]u8{ 139, 2, 128, 97, 98, 97, 98, 97, 98, 3 };
    try std.testing.expectError(error.CorruptCompressedData, decodeBrotli(&(stream ++ [_]u8{0}), &out));
    try std.testing.expectError(error.CorruptCompressedData, decodeBrotli(&.{ 6, 0 }, out[0..0]));
}

test "[failure] - [brotli]: rejects output that differs from the declared size" {
    const stream = [_]u8{ 139, 2, 128, 97, 98, 97, 98, 97, 98, 3 };
    var out: [6]u8 = undefined;
    try std.testing.expectError(error.DecompressedSizeMismatch, decodeBrotli(&stream, out[0..5]));
    var long: [7]u8 = undefined;
    try std.testing.expectError(error.DecompressedSizeMismatch, decodeBrotli(&stream, &long));
}

test "[unit] - [brotli]: encodes streams that decode to their input at every quality" {
    const text = comptime compat.repeatSlice("abcabcabc", 50);
    var packed_bytes: [text.len + 64]u8 = undefined;
    var out: [text.len]u8 = undefined;
    for ([_]i32{ 0, 5, 11 }) |quality| {
        const len = try compressBrotli(text, &packed_bytes, quality);
        try decodeBrotli(packed_bytes[0..len], &out);
        try std.testing.expectEqualStrings(text, &out);
    }
}

test "[unit] - [crc32]: the check value of 123456789 is CBF43926" {
    try std.testing.expectEqual(@as(u32, 0xcbf43926), crc32("123456789"));
}

test "[edge] - [crc32]: every length up to 40 bytes matches the standard library" {
    var bytes: [40]u8 = undefined;
    for (&bytes, 0..) |*byte, i| byte.* = @truncate(i *% 151 +% 7);
    for (0..bytes.len + 1) |length| {
        try std.testing.expectEqual(std.hash.Crc32.hash(bytes[0..length]), crc32(bytes[0..length]));
    }
}

test "[property] - [crc32]: pieces folded in turn give the checksum of the whole" {
    var bytes: [77]u8 = undefined;
    for (&bytes, 0..) |*byte, i| byte.* = @truncate(i *% 89 +% 3);
    for (0..bytes.len + 1) |split| {
        const state = updateCrc32(updateCrc32(crc32_of_nothing, bytes[0..split]), bytes[split..]);
        try std.testing.expectEqual(crc32(&bytes), state);
    }
}

test "[property] - [crc32]: a long input matches the standard library" {
    var bytes: [4099]u8 = undefined;
    var state: u32 = 0x9e3779b9;
    for (&bytes) |*byte| {
        state = state *% 1664525 +% 1013904223;
        byte.* = @truncate(state >> 24);
    }
    try std.testing.expectEqual(std.hash.Crc32.hash(&bytes), crc32(&bytes));
    try std.testing.expectEqual(std.hash.Crc32.hash(bytes[3..]), crc32(bytes[3..]));
}
