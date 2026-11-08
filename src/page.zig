//! Parses Parquet page headers and walks the pages of one column chunk.
//!
//! Every size in a header is checked before it is used as a slice bound:
//! negative sizes, level lengths larger than the page, and payloads past the
//! end of the chunk return named errors in every build mode.

const std = @import("std");

const metadata = @import("metadata.zig");
const compat = @import("compat.zig");
const thrift = @import("thrift.zig");

const Encoding = metadata.Encoding;

pub const PageType = enum(i32) {
    data_page = 0,
    index_page = 1,
    dictionary_page = 2,
    data_page_v2 = 3,
    _,
};

pub const DataPage = struct {
    num_values: u32,
    encoding: Encoding,
    definition_level_encoding: Encoding,
    repetition_level_encoding: Encoding,
};

pub const DataPageV2 = struct {
    num_values: u32,
    num_nulls: u32,
    num_rows: u32,
    encoding: Encoding,
    definition_levels_byte_length: u32,
    repetition_levels_byte_length: u32,
    is_compressed: bool,
};

pub const DictionaryPage = struct {
    num_values: u32,
    encoding: Encoding,
};

pub const Header = struct {
    page_type: PageType,
    uncompressed_size: u32,
    compressed_size: u32,
    crc: ?u32 = null,
    data: ?DataPage = null,
    data_v2: ?DataPageV2 = null,
    dictionary: ?DictionaryPage = null,
};

pub const Page = struct {
    header: Header,
    /// The stored page bytes after the header, `compressed_size` long.
    payload: []const u8,
    /// Offset of the page header from the start of the chunk.
    offset: usize,
};

pub const Error = error{ InvalidThrift, CorruptPage, Truncated };

/// Parses one page header from the start of `bytes` and returns it with the
/// number of header bytes consumed.
pub fn parseHeader(bytes: []const u8) Error!struct { header: Header, len: usize } {
    var r = thrift.Reader.init(bytes);
    var header: Header = .{ .page_type = .data_page, .uncompressed_size = 0, .compressed_size = 0 };
    var seen: u8 = 0;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .i32) {
            header.page_type = compat.enumFromInt(PageType, try r.readI32());
            seen |= 1;
        } else return error.InvalidThrift,
        2 => if (field.type == .i32) {
            header.uncompressed_size = try readSize(&r);
            seen |= 2;
        } else return error.InvalidThrift,
        3 => if (field.type == .i32) {
            header.compressed_size = try readSize(&r);
            seen |= 4;
        } else return error.InvalidThrift,
        4 => if (field.type == .i32) {
            header.crc = @bitCast(try r.readI32());
        } else return error.InvalidThrift,
        5 => if (field.type == .@"struct") {
            header.data = try parseDataPage(&r);
        } else return error.InvalidThrift,
        7 => if (field.type == .@"struct") {
            header.dictionary = try parseDictionaryPage(&r);
        } else return error.InvalidThrift,
        8 => if (field.type == .@"struct") {
            header.data_v2 = try parseDataPageV2(&r);
        } else return error.InvalidThrift,
        else => try r.skipField(field.type),
    };
    if (seen != 7) return error.InvalidThrift;
    switch (header.page_type) {
        .data_page => if (header.data == null) return error.InvalidThrift,
        .dictionary_page => if (header.dictionary == null) return error.InvalidThrift,
        .data_page_v2 => {
            const v2 = header.data_v2 orelse return error.InvalidThrift;
            const levels = @as(u64, v2.definition_levels_byte_length) + v2.repetition_levels_byte_length;
            if (levels > header.compressed_size or levels > header.uncompressed_size) return error.CorruptPage;
            if (v2.num_nulls > v2.num_values or v2.num_rows > v2.num_values) return error.CorruptPage;
        },
        else => {},
    }
    return .{ .header = header, .len = r.pos };
}

/// Iterates the pages stored in one column chunk's bytes.
pub const Iterator = struct {
    bytes: []const u8,
    pos: usize = 0,
    /// A page must start before this offset: the chunk's declared end. Bytes
    /// past it are read only for a legacy file, where a page that starts inside
    /// the chunk may finish past its end.
    start_limit: usize = std.math.maxInt(usize),

    pub fn next(it: *Iterator) Error!?Page {
        if (it.pos == it.bytes.len or it.pos >= it.start_limit) return null;
        const start = it.pos;
        const parsed = try parseHeader(it.bytes[start..]);
        const payload_start = start + parsed.len;
        if (parsed.header.compressed_size > it.bytes.len - payload_start) return error.Truncated;
        const payload = it.bytes[payload_start..][0..parsed.header.compressed_size];
        it.pos = payload_start + payload.len;
        return .{ .header = parsed.header, .payload = payload, .offset = start };
    }
};

/// Returns whether `payload` matches the header's CRC-32 (the gzip
/// polynomial over the stored page bytes). A header without a CRC matches.
pub fn checksumMatches(header: Header, payload: []const u8) bool {
    const expected = header.crc orelse return true;
    return std.hash.Crc32.hash(payload) == expected;
}

fn readSize(r: *thrift.Reader) thrift.Error!u32 {
    const size = try r.readI32();
    if (size < 0) return error.InvalidThrift;
    return @intCast(size);
}

fn parseDataPage(r: *thrift.Reader) thrift.Error!DataPage {
    try r.enter();
    defer r.depth -= 1;
    var page: DataPage = .{
        .num_values = 0,
        .encoding = .plain,
        .definition_level_encoding = .rle,
        .repetition_level_encoding = .rle,
    };
    var seen: u8 = 0;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .i32) {
            page.num_values = try readSize(r);
            seen |= 1;
        } else return error.InvalidThrift,
        2 => if (field.type == .i32) {
            page.encoding = compat.enumFromInt(Encoding, try r.readI32());
            seen |= 2;
        } else return error.InvalidThrift,
        3 => if (field.type == .i32) {
            page.definition_level_encoding = compat.enumFromInt(Encoding, try r.readI32());
            seen |= 4;
        } else return error.InvalidThrift,
        4 => if (field.type == .i32) {
            page.repetition_level_encoding = compat.enumFromInt(Encoding, try r.readI32());
            seen |= 8;
        } else return error.InvalidThrift,
        else => try r.skipField(field.type),
    };
    if (seen != 15) return error.InvalidThrift;
    return page;
}

fn parseDataPageV2(r: *thrift.Reader) thrift.Error!DataPageV2 {
    try r.enter();
    defer r.depth -= 1;
    var page: DataPageV2 = .{
        .num_values = 0,
        .num_nulls = 0,
        .num_rows = 0,
        .encoding = .plain,
        .definition_levels_byte_length = 0,
        .repetition_levels_byte_length = 0,
        .is_compressed = true,
    };
    var seen: u8 = 0;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .i32) {
            page.num_values = try readSize(r);
            seen |= 1;
        } else return error.InvalidThrift,
        2 => if (field.type == .i32) {
            page.num_nulls = try readSize(r);
            seen |= 2;
        } else return error.InvalidThrift,
        3 => if (field.type == .i32) {
            page.num_rows = try readSize(r);
            seen |= 4;
        } else return error.InvalidThrift,
        4 => if (field.type == .i32) {
            page.encoding = compat.enumFromInt(Encoding, try r.readI32());
            seen |= 8;
        } else return error.InvalidThrift,
        5 => if (field.type == .i32) {
            page.definition_levels_byte_length = try readSize(r);
            seen |= 16;
        } else return error.InvalidThrift,
        6 => if (field.type == .i32) {
            page.repetition_levels_byte_length = try readSize(r);
            seen |= 32;
        } else return error.InvalidThrift,
        7 => if (field.isBool()) {
            page.is_compressed = field.boolValue();
        } else return error.InvalidThrift,
        else => try r.skipField(field.type),
    };
    if (seen != 63) return error.InvalidThrift;
    return page;
}

fn parseDictionaryPage(r: *thrift.Reader) thrift.Error!DictionaryPage {
    try r.enter();
    defer r.depth -= 1;
    var page: DictionaryPage = .{ .num_values = 0, .encoding = .plain };
    var seen: u8 = 0;
    var last: i16 = 0;
    while (try r.readFieldBegin(&last)) |field| switch (field.id) {
        1 => if (field.type == .i32) {
            page.num_values = try readSize(r);
            seen |= 1;
        } else return error.InvalidThrift,
        2 => if (field.type == .i32) {
            page.encoding = compat.enumFromInt(Encoding, try r.readI32());
            seen |= 2;
        } else return error.InvalidThrift,
        else => try r.skipField(field.type),
    };
    if (seen != 3) return error.InvalidThrift;
    return page;
}

test "[unit] - [page header]: parses a v1 data page header and its payload bounds" {
    // type 0, uncompressed 3, compressed 3, crc -1, data_page_header
    // { num_values 2, encoding PLAIN, def RLE, rep RLE }, then the payload.
    const bytes = [_]u8{ 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x15, 0x01, 0x1c, 0x15, 0x04, 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x00, 0x00, 'a', 'b', 'c' };
    var it: Iterator = .{ .bytes = &bytes };
    const page = (try it.next()).?;
    try std.testing.expectEqual(PageType.data_page, page.header.page_type);
    try std.testing.expectEqual(@as(u32, 3), page.header.compressed_size);
    try std.testing.expectEqual(@as(?u32, 0xffffffff), page.header.crc);
    try std.testing.expectEqual(@as(u32, 2), page.header.data.?.num_values);
    try std.testing.expectEqual(Encoding.plain, page.header.data.?.encoding);
    try std.testing.expectEqual(Encoding.rle, page.header.data.?.definition_level_encoding);
    try std.testing.expectEqualStrings("abc", page.payload);
    try std.testing.expectEqual(@as(?Page, null), try it.next());

    var short: Iterator = .{ .bytes = bytes[0 .. bytes.len - 1] };
    try std.testing.expectError(error.Truncated, short.next());
}

test "[failure] - [page iterator]: returns no page that starts past the declared end" {
    // A complete v1 data page, but the chunk declares zero bytes: the page
    // starts at the declared end and is not returned.
    const bytes = [_]u8{ 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x15, 0x01, 0x1c, 0x15, 0x04, 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x00, 0x00, 'a', 'b', 'c' };
    var it: Iterator = .{ .bytes = &bytes, .start_limit = 0 };
    try std.testing.expectEqual(@as(?Page, null), try it.next());
}

test "[failure] - [page header]: rejects negative sizes and oversized v2 level lengths" {
    // compressed size -1.
    const negative = [_]u8{ 0x15, 0x00, 0x15, 0x00, 0x15, 0x01, 0x00 };
    try std.testing.expectError(error.InvalidThrift, parseHeader(&negative));
    // v2 page, sizes 4, levels 3 + 2 > 4.
    const v2 = [_]u8{ 0x15, 0x06, 0x15, 0x08, 0x15, 0x08, 0x5c, 0x15, 0x04, 0x15, 0x00, 0x15, 0x04, 0x15, 0x00, 0x15, 0x06, 0x15, 0x04, 0x00, 0x00 };
    try std.testing.expectError(error.CorruptPage, parseHeader(&v2));
    // A data page without its data_page_header.
    const missing = [_]u8{ 0x15, 0x00, 0x15, 0x00, 0x15, 0x00, 0x00 };
    try std.testing.expectError(error.InvalidThrift, parseHeader(&missing));
}

test "[failure] - [page header]: rejects a known field with the wrong wire type" {
    // The v1 data page header from the parsing test, with field 2 (uncompressed
    // size) written as an empty binary.
    const binary_size = [_]u8{ 0x15, 0x00, 0x18, 0x00, 0x15, 0x06, 0x15, 0x01, 0x1c, 0x15, 0x04, 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x00, 0x00, 'a', 'b', 'c' };
    try std.testing.expectError(error.InvalidThrift, parseHeader(&binary_size));
    // data_page_header (field 5) written as an i32 with value 1.
    const struct_as_scalar = [_]u8{ 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x15, 0x01, 0x15, 0x02, 0x00, 'a', 'b', 'c' };
    try std.testing.expectError(error.InvalidThrift, parseHeader(&struct_as_scalar));
}

test "[unit] - [page header]: skips an unknown field id" {
    // The v1 data page header from the parsing test, followed by field 9 (not
    // defined by the format) as an i32 with value 7.
    const bytes = [_]u8{ 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x15, 0x01, 0x1c, 0x15, 0x04, 0x15, 0x00, 0x15, 0x06, 0x15, 0x06, 0x00, 0x45, 0x0e, 0x00, 'a', 'b', 'c' };
    const parsed = try parseHeader(&bytes);
    try std.testing.expectEqual(@as(u32, 2), parsed.header.data.?.num_values);
    try std.testing.expectEqual(bytes.len - 3, parsed.len);
}
