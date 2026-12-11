//! The body of a Snappy page, decompressed as its values are read.
//!
//! A `Window` holds one part of the body and moves on as its reader asks for later bytes, so a
//! large page is never held whole. A copy in a Snappy page takes bytes from earlier output.
//! Snappy's own encoder cuts its input into blocks of 64 KiB, and no copy leaves its block, so a
//! part that ends with a block needs none of the bytes before it. Other encoders reach back as
//! far across blocks, and the format allows any distance. A page with a copy from before the
//! part is decompressed whole, and later windows of its column keep the last 64 KiB.
//!
//! The stored bytes come from a `Source` in parts too, and nothing of them is kept.

const std = @import("std");

const snappy = @import("snappy.zig");

pub const Error = error{ CorruptCompressedData, DecompressedSizeMismatch, Truncated, OutOfMemory };

pub const Buffer = std.array_list.Aligned(u8, .@"16");

/// Bytes that a window holds, and those of a block that Snappy's encoders compress alone. The
/// window has room for one block, and for what a step of decoding takes from the one before.
pub const capacity = 96 * 1024;
const block = 64 * 1024;

/// The most output of an element that is not a literal, which a part is never cut in.
const longest_copy = 64;

/// The stored bytes of a page.
pub const Source = struct {
    context: *anyopaque,
    /// Returns `size` bytes from `offset` in the page on, or as many as it can hold, which is
    /// more than `snappy.Decoder.ahead`, or null when they cannot be read. They stay valid until
    /// the next call.
    read: *const fn (context: *anyopaque, offset: usize, size: usize) ?[]const u8,
};

pub const Window = struct {
    /// Bytes of the body, and of the page as it is stored.
    size: usize,
    stored_size: usize,
    /// Where the first element of the block is, after the block's length, and the next one.
    first: usize,
    stored: usize,
    /// The part of the body that the buffer holds from its first byte on.
    start: usize = 0,
    end: usize = 0,
    decoder: snappy.Decoder = .{},
    /// Whether copies cross blocks, so that the last 64 KiB stay when the part moves.
    slides: bool,

    pub fn init(source: Source, stored_size: usize, size: usize, slides: bool) Error!Window {
        const front = source.read(source.context, 0, @min(stored_size, 5)) orelse return error.Truncated;
        const head = snappy.header(front) orelse return error.CorruptCompressedData;
        if (head.size != size) return error.DecompressedSizeMismatch;
        return .{ .size = size, .stored_size = stored_size, .first = head.first, .stored = head.first, .slides = slides };
    }

    /// Makes `buffer` hold the body from `from` to `from + count`, or to its end. No later call
    /// may ask for bytes before `from`. The buffer grows when it has not the room.
    pub fn reach(window: *Window, allocator: std.mem.Allocator, buffer: *Buffer, source: Source, from: usize, count: usize) Error!void {
        const until = @min(from +| count, window.size);
        if (until <= window.end) return;
        std.debug.assert(from >= window.start);
        const behind = if (window.slides) window.end -| block else std.mem.alignBackward(usize, window.end, block);
        const kept = @max(window.start, @min(from, behind));
        const room = @min(until + longest_copy, window.size) - kept;
        if (room > buffer.capacity) {
            buffer.items.len = window.end - window.start;
            try buffer.ensureTotalCapacityPrecise(allocator, room);
        }
        const bytes = buffer.allocatedSlice();
        if (kept > window.start) @memmove(bytes[0 .. window.end - kept], bytes[kept - window.start .. window.end - window.start]);
        window.start = kept;
        // A part that ends with a block leaves nothing to keep, unless too little is new then.
        const end = std.mem.alignBackward(usize, kept + bytes.len, block);
        const limit = if (!window.slides and end >= until and end -| window.end >= bytes.len / 2) end - kept else bytes.len;
        if (!try window.extend(bytes[0..limit], source)) try window.restart(allocator, buffer, source);
        if (until > window.end) return error.CorruptCompressedData;
    }

    /// The bytes from `from` on that `buffer` holds. They stay until the window moves.
    pub fn held(window: *const Window, buffer: *const Buffer, from: usize) []const u8 {
        return buffer.allocatedSlice()[from - window.start .. window.end - window.start];
    }

    /// Decompresses the rest of the body and checks that the page ends with it.
    pub fn finish(window: *Window, allocator: std.mem.Allocator, buffer: *Buffer, source: Source) Error!void {
        while (window.end < window.size) try window.reach(allocator, buffer, source, window.end, 1);
        if (window.stored != window.stored_size or !window.decoder.isDone()) return error.CorruptCompressedData;
    }

    /// Fills `bytes` from the end of the part on. Returns false at a copy from before the part.
    fn extend(window: *Window, bytes: []u8, source: Source) Error!bool {
        const limit = @min(bytes.len, window.size - window.start);
        while (window.end - window.start < limit) {
            const left = window.stored_size - window.stored;
            if (left == 0) return error.CorruptCompressedData;
            // About what the room takes at the page's ratio.
            const room = limit - (window.end - window.start);
            const wanted = room / 32 + 512 + @as(usize, @intCast(@as(u128, room) * window.stored_size / window.size));
            const input = source.read(source.context, window.stored, @min(left, wanted)) orelse return error.Truncated;
            const at = window.end - window.start;
            const part = window.decoder.decode(input, input.len == left, bytes[0..limit], at);
            // The page ends inside an element.
            if (part.read > input.len) return error.CorruptCompressedData;
            window.stored += part.read;
            window.end = window.start + part.end;
            if (part.bad_copy) return if (window.start > 0) false else error.CorruptCompressedData;
            // The next element does not fit the room, or the page ends inside it.
            if (part.read == 0 and part.end == at) break;
        }
        return true;
    }

    /// Decompresses the page from its start, whole.
    fn restart(window: *Window, allocator: std.mem.Allocator, buffer: *Buffer, source: Source) Error!void {
        buffer.clearAndFree(allocator);
        try buffer.ensureTotalCapacityPrecise(allocator, window.size);
        window.* = .{ .size = window.size, .stored_size = window.stored_size, .first = window.first, .stored = window.first, .slides = true };
        _ = try window.extend(buffer.allocatedSlice(), source);
    }
};

const TestSource = struct {
    bytes: []const u8,
    /// Bytes of a read at most, and how many of `bytes` can be read.
    piece: usize,
    readable: usize,

    fn source(from: *TestSource) Source {
        return .{ .context = from, .read = read };
    }

    fn read(context: *anyopaque, offset: usize, size: usize) ?[]const u8 {
        const from: *TestSource = @ptrCast(@alignCast(context));
        const count = @min(size, from.piece);
        if (offset + count > from.readable) return null;
        return from.bytes[offset..][0..count];
    }
};

/// Returns the block of `raw`, which the caller frees.
fn encodeBody(gpa: std.mem.Allocator, raw: []const u8) ![]u8 {
    const encoder = try gpa.create(snappy.Encoder);
    defer gpa.destroy(encoder);
    const room = try gpa.alloc(u8, snappy.maxEncodedSize(raw.len));
    defer gpa.free(room);
    return gpa.dupe(u8, room[0..encoder.encode(raw, room)]);
}

/// Reads the body of `stored` in steps of random sizes and checks each against `raw`. Returns
/// whether the page was decompressed whole.
fn expectBody(random: std.Random, stored: []const u8, raw: []const u8, slides: bool) !bool {
    const gpa = std.testing.allocator;
    const least = snappy.Decoder.ahead + 1;
    var from: TestSource = .{ .bytes = stored, .piece = random.intRangeAtMost(usize, least, stored.len + least), .readable = stored.len };
    var buffer: Buffer = .empty;
    defer buffer.deinit(gpa);
    try buffer.ensureTotalCapacityPrecise(gpa, @min(raw.len, capacity));
    var window: Window = try .init(from.source(), stored.len, raw.len, slides);
    var at: usize = 0;
    while (at < raw.len) {
        const count = @min(raw.len - at, random.intRangeAtMost(usize, 1, 60_000));
        try window.reach(gpa, &buffer, from.source(), at, count);
        try std.testing.expectEqualSlices(u8, raw[at..][0..count], window.held(&buffer, at)[0..count]);
        at += count;
    }
    try window.finish(gpa, &buffer, from.source());
    return buffer.capacity >= raw.len;
}

test "[property] - [snappy window]: a body read in parts is the body read whole" {
    const gpa = std.testing.allocator;
    var prng: std.Random.DefaultPrng = .init(std.testing.random_seed);
    const random = prng.random();
    const raw = try gpa.alloc(u8, 700_000);
    defer gpa.free(raw);
    // Runs that repeat, words from a small set, and noise, so copies and long literals alternate.
    var i: usize = 0;
    while (i < raw.len) {
        const part = raw[i..@min(raw.len, i + random.intRangeAtMost(usize, 1, 30_000))];
        switch (random.uintLessThan(u8, 3)) {
            0 => @memset(part, random.int(u8)),
            1 => for (part) |*byte| {
                byte.* = "abcdefgh"[random.uintLessThan(usize, 8)];
            },
            else => random.bytes(part),
        }
        i += part.len;
    }
    const stored = try encodeBody(gpa, raw);
    defer gpa.free(stored);
    for ([_]bool{ false, true }) |slides| try std.testing.expect(!try expectBody(random, stored, raw, slides));
}

test "[edge] - [snappy window]: a copy from before the window gives the page whole" {
    const gpa = std.testing.allocator;
    var prng: std.Random.DefaultPrng = .init(1);
    // Literals of 60 bytes, each followed by a copy of 64 from `offset` bytes back, once the
    // output is that long: within the last 64 KiB, but across blocks, and from the start.
    for ([_]usize{ 60_000, 299_000 }) |offset| {
        var raw: std.ArrayList(u8) = .empty;
        defer raw.deinit(gpa);
        var elements: std.ArrayList(u8) = .empty;
        defer elements.deinit(gpa);
        while (raw.items.len < 400_000) {
            try elements.append(gpa, 59 << 2);
            const literal = try raw.addManyAsSlice(gpa, 60);
            prng.random().bytes(literal);
            try elements.appendSlice(gpa, literal);
            if (raw.items.len < offset) continue;
            try elements.append(gpa, 63 << 2 | 3);
            try elements.appendSlice(gpa, std.mem.asBytes(&std.mem.nativeToLittle(u32, @intCast(offset))));
            const from = raw.items.len - offset;
            try raw.ensureUnusedCapacity(gpa, 64);
            raw.appendSliceAssumeCapacity(raw.items[from..][0..64]);
        }
        var stored: std.ArrayList(u8) = .empty;
        defer stored.deinit(gpa);
        var length = raw.items.len;
        while (length >= 0x80) : (length >>= 7) try stored.append(gpa, @as(u8, @truncate(length)) | 0x80);
        try stored.append(gpa, @intCast(length));
        try stored.appendSlice(gpa, elements.items);
        try std.testing.expect(try expectBody(prng.random(), stored.items, raw.items, false));
        // A window that keeps the last 64 KiB finds the nearer ones.
        try std.testing.expectEqual(offset > block, try expectBody(prng.random(), stored.items, raw.items, true));
    }
}

test "[failure] - [snappy window]: a damaged or short page fails, and leaks nothing" {
    const gpa = std.testing.allocator;
    var prng: std.Random.DefaultPrng = .init(std.testing.random_seed);
    const random = prng.random();
    const raw = try gpa.alloc(u8, 300_000);
    defer gpa.free(raw);
    for (raw, 0..) |*byte, i| byte.* = if (i / 1000 % 3 == 0) random.int(u8) else @truncate(i / 7);
    const stored = try encodeBody(gpa, raw);
    defer gpa.free(stored);
    for (0..40) |round| {
        const bytes = try gpa.dupe(u8, stored);
        defer gpa.free(bytes);
        var from: TestSource = .{ .bytes = bytes, .piece = 100_000, .readable = bytes.len };
        var size = bytes.len;
        if (round % 2 == 0) from.readable = random.uintLessThan(usize, bytes.len) else {
            size = random.uintLessThan(usize, bytes.len);
            from.bytes = bytes[0..size];
            from.readable = size;
        }
        for (0..random.uintLessThan(usize, 4)) |_| bytes[random.intRangeLessThan(usize, 3, bytes.len)] +%= 1;
        var buffer: Buffer = .empty;
        defer buffer.deinit(gpa);
        try buffer.ensureTotalCapacityPrecise(gpa, 200_000);
        var window = Window.init(from.source(), size, raw.len, round % 3 == 0) catch continue;
        // Whatever is wrong with it, the page is not all there.
        if (window.finish(gpa, &buffer, from.source())) |_| return error.TestUnexpectedResult else |_| {}
    }
}
