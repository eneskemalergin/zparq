//! Fixtures shared by the public suites: small files written by PyArrow with
//! the recipes in `tools/fixtures.py`, embedded once.

pub const fixtures = struct {
    pub const byte_stream_split = @embedFile("data/byte_stream_split.parquet");
    pub const delta_byte_array = @embedFile("data/delta_byte_array.parquet");
    pub const delta_fixed = @embedFile("data/delta_fixed.parquet");
    pub const delta_length_byte_array = @embedFile("data/delta_length_byte_array.parquet");
    pub const dictionary_fallback = @embedFile("data/dictionary_fallback.parquet");
    pub const dictionary_v2 = @embedFile("data/dictionary_v2.parquet");
    pub const flat_plain = @embedFile("data/flat_plain.parquet");
    pub const gzip_v1 = @embedFile("data/gzip_v1.parquet");
    pub const gzip_v2 = @embedFile("data/gzip_v2.parquet");
    pub const int96 = @embedFile("data/int96.parquet");
    pub const logical_types = @embedFile("data/logical_types.parquet");
    pub const nested = @embedFile("data/nested.parquet");
    pub const nested_strings = @embedFile("data/nested_strings.parquet");
    pub const plain_crc = @embedFile("data/plain_crc.parquet");
    pub const snappy_v1 = @embedFile("data/snappy_v1.parquet");
    pub const snappy_v2 = @embedFile("data/snappy_v2.parquet");
    pub const zstd_v1 = @embedFile("data/zstd_v1.parquet");
    pub const zstd_v2 = @embedFile("data/zstd_v2.parquet");
};
