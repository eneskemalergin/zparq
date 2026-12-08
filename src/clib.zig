//! Declarations of the system C codec libraries that build.zig links: libzstd,
//! libdeflate, libsnappy, and liblz4. Brotli is declared in `brotli.zig`.

// Zstd frames are decoded by libzstd; gzip members are inflated and deflated
// by libdeflate, which also computes the CRC-32 of pages.
pub const ZstdContext = opaque {};
pub extern fn ZSTD_createDCtx() ?*ZstdContext;
pub extern fn ZSTD_freeDCtx(context: *ZstdContext) usize;
pub extern fn ZSTD_decompressDCtx(context: *ZstdContext, dst: [*]u8, capacity: usize, src: [*]const u8, size: usize) usize;
pub extern fn ZSTD_isError(code: usize) c_uint;
pub extern fn ZSTD_getErrorCode(code: usize) c_int;
pub const zstd_error_dictionary_wrong = 32;
pub const zstd_error_dst_size_too_small = 70;

pub const Decompressor = opaque {};
pub const Compressor = opaque {};
pub const ZstdCompressor = opaque {};
pub extern fn ZSTD_createCCtx() ?*ZstdCompressor;
pub extern fn ZSTD_freeCCtx(context: *ZstdCompressor) usize;
pub extern fn ZSTD_compressCCtx(context: *ZstdCompressor, dst: [*]u8, dst_capacity: usize, src: [*]const u8, src_size: usize, level: c_int) usize;
pub extern fn ZSTD_compressBound(src_size: usize) usize;
pub extern fn libdeflate_alloc_decompressor() ?*Decompressor;
pub extern fn libdeflate_free_decompressor(decompressor: *Decompressor) void;
pub extern fn libdeflate_gzip_decompress_ex(
    decompressor: *Decompressor,
    in: [*]const u8,
    in_nbytes: usize,
    out: [*]u8,
    out_nbytes_avail: usize,
    actual_in_nbytes_ret: *usize,
    actual_out_nbytes_ret: *usize,
) c_int;
pub extern fn libdeflate_alloc_compressor(level: c_int) ?*Compressor;
pub extern fn libdeflate_free_compressor(compressor: *Compressor) void;
pub extern fn libdeflate_gzip_compress(compressor: *Compressor, in: [*]const u8, in_nbytes: usize, out: [*]u8, out_nbytes_avail: usize) usize;
pub extern fn libdeflate_crc32(crc: u32, buffer: [*]const u8, len: usize) u32;
pub const libdeflate_success = 0;
pub const libdeflate_insufficient_space = 3;

// Snappy blocks are decoded by libsnappy and LZ4 blocks by liblz4.
pub extern fn snappy_uncompressed_length(compressed: [*]const u8, length: usize, result: *usize) c_int;
pub extern fn snappy_uncompress(compressed: [*]const u8, length: usize, uncompressed: [*]u8, uncompressed_length: *usize) c_int;
pub extern fn snappy_compress(input: [*]const u8, input_length: usize, compressed: [*]u8, compressed_length: *usize) c_int;
/// Decodes a block that arrives in pieces (`snappy_pieces.cc`).
pub extern fn zparq_snappy_uncompress_pieces(context: *anyopaque, next: *const fn (*anyopaque, *usize) callconv(.c) ?[*]const u8, length: usize, output: [*]u8, size: usize) c_int;
/// Decodes the elements of a block that `input` holds into a window (`snappy_build.cc`).
pub extern fn zparq_snappy_decode_part(input: [*]const u8, size: usize, used: *usize, window: [*]u8, at: *usize, limit: usize, literal: *usize) c_int;
pub extern fn snappy_max_compressed_length(source_length: usize) usize;
pub extern fn LZ4_decompress_safe(src: [*]const u8, dst: [*]u8, compressed_size: c_int, dst_capacity: c_int) c_int;
pub extern fn LZ4_compress_default(src: [*]const u8, dst: [*]u8, src_size: c_int, dst_capacity: c_int) c_int;
pub extern fn LZ4_compressBound(input_size: c_int) c_int;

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
