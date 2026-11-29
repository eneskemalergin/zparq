//! Checks that bytes are valid UTF-8, a vector at a time.
//!
//! Whether a byte may stand where it does depends on it and the three bytes before
//! it alone, so every rule is a comparison of the bytes with themselves shifted by
//! one, two, and three places.

const std = @import("std");

const width = 32;
const Bytes = @Vector(width, u8);
/// The bytes before a block that its check reads.
const reach = 3;

fn splat(byte: u8) Bytes {
    return @splat(byte);
}

fn mask(condition: @Vector(width, bool)) Bytes {
    return @select(u8, condition, splat(0xff), splat(0));
}

/// Nonzero where a byte of the block at `window[reach..]` breaks a rule. The block's
/// last characters may be incomplete; the block after it, or `endsWhole`, finds that.
fn faults(window: *const [reach + width]u8) Bytes {
    const bytes: Bytes = window[3..][0..width].*;
    const before1: Bytes = window[2..][0..width].*;
    const before2: Bytes = window[1..][0..width].*;
    const before3: Bytes = window[0..][0..width].*;
    // A lead byte of a character of n bytes is followed by n - 1 continuation bytes,
    // and a continuation byte stands nowhere else.
    const due = mask(before1 >= splat(0xc0)) | mask(before2 >= splat(0xe0)) | mask(before3 >= splat(0xf0));
    const continuation = mask(bytes & splat(0xc0) == splat(0x80));
    // Lead bytes that no character has: overlong two-byte forms, and past U+10FFFF.
    const lead = mask(bytes & splat(0xfe) == splat(0xc0)) | mask(bytes >= splat(0xf5));
    // Second bytes that make an overlong form, a surrogate, or a value past U+10FFFF.
    const second = (mask(before1 == splat(0xe0)) & mask(bytes < splat(0xa0))) |
        (mask(before1 == splat(0xed)) & mask(bytes >= splat(0xa0))) |
        (mask(before1 == splat(0xf0)) & mask(bytes < splat(0x90))) |
        (mask(before1 == splat(0xf4)) & mask(bytes >= splat(0x90)));
    return (due ^ continuation) | lead | second;
}

/// Whether the last character of `bytes`, which holds at least `reach` bytes, is whole.
fn endsWhole(bytes: []const u8) bool {
    const last = bytes[bytes.len - reach ..][0..reach];
    return last[2] < 0xc0 and last[1] < 0xe0 and last[0] < 0xf0;
}

/// Whether `bytes` is valid UTF-8: the same answer as `std.unicode.utf8ValidateSlice`.
pub fn isValid(bytes: []const u8) bool {
    // The first two blocks, with zeros before them and after the end of a short text.
    var first: [reach + 2 * width]u8 = @splat(0);
    const head = @min(2 * width, bytes.len);
    @memcpy(first[reach..][0..head], bytes[0..head]);
    if (@reduce(.Or, faults(first[0 .. reach + width])) != 0) return false;
    if (head > width and @reduce(.Or, faults(first[width..][0 .. reach + width])) != 0) return false;
    if (bytes.len == head) return endsWhole(first[0 .. reach + head]);

    var i: usize = 2 * width;
    while (i + 4 * width <= bytes.len) {
        // Text that is ASCII for a while needs no more than its high bits.
        const block: @Vector(4 * width, u8) = bytes[i..][0 .. 4 * width].*;
        if (@reduce(.Or, block) < 0x80) {
            if (!endsWhole(bytes[0..i])) return false;
            i += 4 * width;
            continue;
        }
        var found = splat(0);
        for (0..4) |_| {
            found |= faults(bytes[i - reach ..][0 .. reach + width]);
            i += width;
        }
        if (@reduce(.Or, found) != 0) return false;
    }
    while (i + width <= bytes.len) : (i += width) {
        if (@reduce(.Or, faults(bytes[i - reach ..][0 .. reach + width])) != 0) return false;
    }
    // The last block may cover bytes that were checked; checking them again is the same.
    if (i < bytes.len and @reduce(.Or, faults(bytes[bytes.len - width - reach ..][0 .. reach + width])) != 0) return false;
    return endsWhole(bytes);
}

/// Compares `isValid` with the standard library on `text` behind `before` and in front of
/// `after` bytes of ASCII.
fn expectAsStandard(text: []const u8, before: usize, after: usize) !void {
    var buffer: [160]u8 = @splat('a');
    @memcpy(buffer[before..][0..text.len], text);
    const whole = buffer[0 .. before + text.len + after];
    try std.testing.expectEqual(std.unicode.utf8ValidateSlice(whole), isValid(whole));
}

test "[property] - [utf8]: every lead byte is judged as the standard library does with each kind of byte after it" {
    // The second bytes on both sides of every place where a rule changes.
    const seconds = [_]u8{ 0x00, 0x7f, 0x80, 0x8f, 0x90, 0x9f, 0xa0, 0xbf, 0xc0, 0xff };
    for (0..256) |lead| for (seconds) |second| {
        const text = [_]u8{ @intCast(lead), second, 0x80, 0x80 };
        // Alone, and across the first two blocks.
        for (1..5) |len| try expectAsStandard(text[0..len], if (len % 2 == 0) 0 else 30, 0);
        try expectAsStandard(&text, 30, 40);
    };
}

test "[edge] - [utf8]: characters and faults are seen at every offset of a block" {
    const texts = [_][]const u8{
        "é",
        "€",
        "\u{10ffff}",
        "\u{d7ff}\u{e000}",
        "\xc3",
        "\xe2\x82",
        "\xf0\x9f\x98",
        "\x80",
        "\xc0\x80",
        "\xe0\x9f\xbf",
        "\xed\xa0\x80",
        "\xf0\x8f\xbf\xbf",
        "\xf4\x90\x80\x80",
        "\xf5\x80\x80\x80",
        "é\xa9",
        "\xe2\x82\xc3\xa9",
    };
    for (texts) |text| for (0..70) |before| {
        try expectAsStandard(text, before, 0);
        try expectAsStandard(text, before, 70);
    };
}

test "[property] - [utf8]: random text with random damage is judged as the standard library does" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var buffer: [700]u8 = undefined;
    var valid: usize = 0;
    for (0..500) |_| {
        var len: usize = 0;
        const target = random.uintLessThan(usize, 600);
        const ascii = random.boolean();
        while (len < target) {
            const limit: u21 = if (ascii and random.uintLessThan(u8, 50) != 0) 0x80 else ([_]u21{ 0x80, 0x800, 0x10000, 0x110000 })[random.uintLessThan(usize, 4)];
            const character = random.uintLessThan(u21, limit);
            if (character >= 0xd800 and character < 0xe000) continue;
            len += try std.unicode.utf8Encode(character, buffer[len..]);
        }
        const text = buffer[0..len];
        try std.testing.expect(isValid(text));
        if (len == 0) continue;
        text[random.uintLessThan(usize, len)] = random.int(u8);
        const cut = text[0..random.uintLessThan(usize, len + 1)];
        valid += @intFromBool(isValid(cut));
        try std.testing.expectEqual(std.unicode.utf8ValidateSlice(cut), isValid(cut));
    }
    try std.testing.expect(valid > 0 and valid < 500);
}
