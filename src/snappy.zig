//! The raw Snappy block format: a decoder that can stop and go on anywhere, and an encoder.
//!
//! A block is the length of its bytes as a varint, and then elements. A literal is a tag and
//! bytes that go to the output as they are. A copy is a tag and an offset, and repeats up to
//! 64 bytes of the output from that far back.
//!
//! What kind of element comes next is hard to predict, but whether it is a common one is not.
//! So the decoder has two loops that take two elements in a step without a branch on their
//! kinds, and leave what is long, overlaps, or stands near an end to a function beside them.
//! Each step has to wait for the tag of the one before, and that sets the pace:
//!
//! - The places where the next tag can be are read at once, and then one of them is picked.
//! - What the next step waits for comes first in the program, and what only moves bytes later,
//!   since a processor takes older instructions first.
//! - Lengths and offsets come from tables, which leaves the arithmetic units to the tags.
//!
//! The encoder follows the search of Google's snappy, https://github.com/google/snappy, whose
//! license is in NOTICE, with a hash that does not depend on the processor, so a block has the
//! same bytes everywhere. It cuts its input into parts of 64 KiB, and no copy leaves its part.

const std = @import("std");
const builtin = @import("builtin");

const bits = @import("bits.zig");

const Error = error{ CorruptCompressedData, DecompressedSizeMismatch };

/// Decodes `block` into `output`, whose length must be the one that the block declares.
pub fn decode(block: []const u8, output: []u8) Error!void {
    const head = header(block) orelse return error.CorruptCompressedData;
    if (head.size != output.len) return error.DecompressedSizeMismatch;
    const elements = block[head.first..];
    var decoder: Decoder = .{};
    const part = decoder.decode(elements, true, output, 0);
    if (!decoder.isDone() or part.read != elements.len or part.end != output.len) return error.CorruptCompressedData;
}

const Header = struct {
    /// Bytes that the block decodes to.
    size: u32,
    /// Where its first element is.
    first: usize,
};

/// Reads the length that a block begins with. Null when it has none.
pub fn header(block: []const u8) ?Header {
    var size: u64 = 0;
    for (block[0..@min(block.len, 5)], 0..) |part, i| {
        size |= @as(u64, part & 0x7f) << @intCast(7 * i);
        if (part < 0x80) return .{ .size = std.math.cast(u32, size) orelse return null, .first = i + 1 };
    }
    return null;
}

// --- Decoder ---

/// Decodes the elements of a block whose bytes come in parts, or go to an output with room for a
/// part of them.
pub const Decoder = struct {
    /// Bytes of a literal that are still to come: the input or the output ended in it.
    literal: usize = 0,
    loop: Loop = .pairs,
    survey: Survey = .{},
    /// Output bytes until the elements ahead are looked at to choose the loop.
    until_survey: usize = first_survey,

    /// Fewer bytes than this can stay unread at the end of an input. Two steps of the second loop
    /// look as far ahead.
    pub const ahead = 138;

    /// A block starts with nothing to repeat, so its first elements tell little.
    const first_survey = 2 * 1024;
    /// Less output than this does not make up for a look at the elements.
    const worth_a_survey = 4 * 1024;
    /// Encoders start over every 64 KiB, so a multiple of that would always show the same place of
    /// such a part.
    const survey_every = 88 * 1024;

    pub const Part = struct {
        /// Bytes of the input that were taken. More than it has when the block ends inside an
        /// element.
        read: usize,
        /// Where the output ends.
        end: usize,
        /// Whether decoding stopped at a copy from before the output, or from no distance.
        bad_copy: bool,
    };

    /// Whether the last part ended after an element.
    pub fn isDone(decoder: *const Decoder) bool {
        return decoder.literal == 0;
    }

    /// Decodes the elements in `input` to `output` from `at` on, until one is not all there or
    /// has no room. The bytes before `at` are the output so far, which copies may repeat, and any
    /// after it may be written. Only a literal is cut. `last` tells that the block ends with this
    /// input. If it does not, fewer than `ahead` bytes can stay unread, and must come again in
    /// front of the next.
    pub fn decode(decoder: *Decoder, input: []const u8, last: bool, output: []u8, at: usize) Part {
        const end = input.ptr + input.len;
        var run: Run = .{
            .base = output.ptr,
            .end = end,
            .readable = end,
            .limit = output.ptr + output.len,
            .literal = decoder.literal,
        };
        var place: Place = .{ .ip = input.ptr, .op = output.ptr + at };
        if (run.literal > 0) place = moreLiteral(&run, place);
        if (run.stop == .none) place = decoder.go(&run, place);
        var left = end - place.ip;
        if (last and run.stop == .end and run.literal == 0 and left > 0 and left < ahead) {
            // The last elements once more, in front of bytes at which both loops stop.
            var tail: [2 * ahead]u8 = @splat(stops_a_loop);
            @memcpy(tail[0..left], place.ip[0..left]);
            run.end = tail[left..].ptr;
            run.readable = tail[tail.len..].ptr;
            run.stop = .none;
            place = decoder.go(&run, .{ .ip = &tail, .op = place.op });
            left = @intFromPtr(run.end) -% @intFromPtr(place.ip);
        }
        decoder.literal = run.literal;
        return .{ .read = input.len -% left, .end = place.op - output.ptr, .bad_copy = run.stop == .copy };
    }

    /// Takes elements until one stops it.
    inline fn go(decoder: *Decoder, run: *Run, from: Place) Place {
        var place = from;
        // The loops tell a copy from before the output by its address, and offsets of up to 64 KiB
        // must not take that below zero.
        const limit = if (@intFromPtr(run.base) >= 1 << 16) @intFromPtr(run.limit) else 0;
        var survey_at = @intFromPtr(place.op) +| decoder.until_survey;
        while (run.stop == .none) {
            if (@intFromPtr(place.op) >= survey_at) {
                if (run.limit - place.op >= worth_a_survey) decoder.loop = decoder.survey.take(place.ip, run.end);
                survey_at = @intFromPtr(place.op) +| survey_every;
            }
            run.until = @min(limit, survey_at);
            place = switch (decoder.loop) {
                .pairs => pairs(run, place),
                .copies => copies(run, place),
            };
            place = one(run, place);
        }
        decoder.until_survey = survey_at -| @intFromPtr(place.op);
        return place;
    }
};

/// The loops, and the elements for which each is the faster one.
const Loop = enum {
    /// A literal or none, and a copy: numbers, where the two take turns.
    pairs,
    /// Any element, and a copy or none: text, where copies follow copies.
    copies,
};

/// What kinds of elements the block has: counts of those looked at, the latest weighing most.
const Survey = struct {
    elements: u32 = 0,
    literals: u32 = 0,
    /// Those of more than 16 bytes that the second loop takes and the first leaves.
    long: u32 = 0,
    /// Copies from less than 64 bytes back.
    near: u32 = 0,

    /// Looks at the elements ahead, and chooses the loop for the ones after them.
    noinline fn take(survey: *Survey, from: [*]const u8, end: [*]const u8) Loop {
        survey.* = .{ .elements = survey.elements / 2, .literals = survey.literals / 2, .long = survey.long / 2, .near = survey.near / 2 };
        var ip = from;
        for (0..64) |_| {
            if (end - ip < 5) break;
            const tag: usize = ip[0];
            const upper = tag >> 2;
            const kind = tag & 3;
            const bytes = load(u16, ip + 1);
            const offset = if (kind == 1) tag >> 5 << 8 | (bytes & 0xff) else bytes;
            const extra = if (kind == 0) upper -| 59 else 0;
            const size = if (extra > 0) 1 + extra +| longLength(ip, extra) else if (kind == 0) upper + 2 else if (kind == 3) 5 else kind + 1;
            survey.elements += 1;
            survey.literals += @intFromBool(kind == 0);
            survey.long += @intFromBool(upper >= 16 and extra == 0 and (kind == 0 or (kind == 2 and offset > upper)));
            survey.near += @intFromBool(kind != 0 and offset < 64);
            if (size >= end - ip) break;
            ip += size;
        }
        // Tenths of a cycle in each loop. The first takes one step for each copy, and leaves for a
        // long element. The second writes 32 bytes at once, and a copy from close by waits for that.
        const first = 130 * (survey.elements - survey.literals) + 700 * survey.long;
        const second = 95 * survey.elements + 50 * survey.near;
        return if (first <= second) .pairs else .copies;
    }
};

/// Where the decoder is in the input and the output.
const Place = extern struct { ip: [*]const u8, op: [*]u8 };

/// What stays the same while elements are taken, and what the functions beside the loops leave.
const Run = struct {
    base: [*]u8,
    end: [*]const u8,
    /// The end of the bytes that may be read, which can be some after the input.
    readable: [*]const u8,
    limit: [*]u8,
    /// Where the loop stops at the latest.
    until: usize = 0,
    literal: usize = 0,
    stop: enum(u8) {
        none,
        /// The next element is not all in the input, or the output has no room for it.
        end,
        /// The next element is a copy from before the output, or from no distance.
        copy,
    } = .none,
};

/// Room for a literal of 60 bytes and a copy of 64, both written in whole vectors.
const roomy = 144;

/// A copy with an offset of four bytes, which no loop takes, in any place of a step.
const stops_a_loop = 3;

/// What a loop needs to know of each tag. An element that the loop does not take has an offset
/// that is less than its length.
const Tags = struct {
    /// The bytes of the element where it comes first in a step, and where it comes second. An
    /// element that waits for the next step has none.
    first: [256]u16,
    second: [256]u8,
    /// The bytes from its tag to the next.
    size: [256]u8,
    /// The part of the two bytes after the tag that belongs to the offset, and what the tag adds.
    low: [256]u32,
    high: [256]u32,

    fn init(comptime loop: Loop) Tags {
        @setEvalBranchQuota(8_000);
        const most = if (loop == .pairs) 16 else 64;
        const too_long = std.math.maxInt(u16);
        var tags: Tags = undefined;
        for (0..256) |tag| {
            const upper = tag >> 2;
            const kind = tag & 3;
            const length = if (kind == 1) 4 + (upper & 7) else upper + 1;
            const taken = kind != 3 and length <= most and !(kind == 0 and upper >= 60);
            tags.size[tag] = if (kind == 0) upper + 2 else kind + 1;
            tags.low[tag] = if (!taken or kind == 0) 0 else if (kind == 1) 0xff else 0xffff;
            tags.high[tag] = if (kind == 1) tag >> 5 << 8 else 0;
            tags.first[tag] = length;
            tags.second[tag] = length;
            if (loop == .pairs) {
                // A copy leaves the place of the literal empty, and only a copy comes second.
                tags.first[tag] = if (kind != 0) 0 else if (taken) length else too_long;
            } else if (kind == 0) {
                // It reads nothing from before, and passes as a far copy. One that comes second
                // waits, whatever its length.
                tags.high[tag] = most;
                tags.second[tag] = 0;
                if (!taken) tags.first[tag] = too_long;
            }
        }
        return tags;
    }

    fn of(comptime loop: Loop) *const Tags {
        return &struct {
            const tags: Tags = .init(loop);
        }.tags;
    }

    /// The offset of the element with this tag, given the two bytes after it.
    inline fn offset(tags: *const Tags, tag: usize, bytes: u16) usize {
        return (bytes & tags.low[tag]) + tags.high[tag];
    }
};

/// Takes steps of a literal, or none, and a copy, until a step is not a common one or either
/// end is near. The copy is read before the literal is written: numbers repeat bytes of the
/// number before, and a processor waits when it reads what two writes under way have written.
noinline fn pairs(run: *const Run, from: Place) callconv(.c) Place {
    const V = @Vector(16, u8);
    const times = 2;
    const need = 20 * (times - 1) + 70;
    const room = 32 * times;
    var ip = from.ip;
    var op = from.op;
    if (run.readable - ip < need or run.until -| @intFromPtr(op) < room) return from;
    const ip_last = @intFromPtr(run.readable) - need;
    const op_last = run.until - room;
    const base = @intFromPtr(run.base);
    const tags = known(Tags.of(.pairs));
    // From the tag of a step to two bytes before the tag of its copy, when there is no literal.
    const none = known(@as(usize, @bitCast(@as(isize, -2))));
    var tag = byteAt(ip);
    var at = known(ip + pick(usize, tag & 3 == 0, tag >> 2, none));
    while (true) {
        inline for (0..times) |k| {
            // The three bytes that each step takes beside its literal and the kind of its copy
            // are added once for all.
            const d = 3 * k;
            const second = byteAt(at + d + 2);
            const next_one = byteAt(at + d + 4);
            const next_two = byteAt(at + d + 5);
            const literal: usize = tags.first[tag];
            const low = load(u16, at + d + 3);
            const ip_next = known(at + (second & 3));
            const tag_next = known(pick(usize, second & 2 == 0, next_one, next_two));
            const at_next = known(ip_next + pick(usize, tag_next & 3 == 0, tag_next >> 2, none));
            const offset = tags.offset(second, low);
            const total = literal + tags.second[second];
            if (offset < total) {
                @branchHint(.unlikely);
                return .{ .ip = ip + d, .op = op };
            }
            const to = op + literal;
            const source = to - offset;
            if (@intFromPtr(source) < base) {
                @branchHint(.unlikely);
                return .{ .ip = ip + d, .op = op };
            }
            const copied: V = source[0..16].*;
            op[0..16].* = @as(V, (ip + d + 1)[0..16].*);
            to[0..16].* = copied;
            op += total;
            ip = ip_next;
            tag = tag_next;
            at = at_next;
        }
        ip += 3 * times;
        at += 3 * times;
        if (@intFromPtr(ip) > ip_last or @intFromPtr(op) > op_last) return .{ .ip = ip, .op = op };
    }
}

/// Takes steps of any element, and a copy or none, until one is not a common one or either end
/// is near.
noinline fn copies(run: *const Run, from: Place) callconv(.c) Place {
    const V = @Vector(32, u8);
    const times = 2;
    const need = 68 * (times - 1) + 70;
    const room = 128 * times;
    var ip = from.ip;
    var op = from.op;
    if (run.readable - ip < need or run.until -| @intFromPtr(op) < room) return from;
    const ip_last = @intFromPtr(run.readable) - need;
    const op_last = run.until - room;
    const base = @intFromPtr(run.base);
    const tags = known(Tags.of(.copies));
    var tag = byteAt(ip);
    while (true) {
        inline for (0..times) |_| {
            const at = known(ip + tags.size[tag]);
            const second = byteAt(at);
            const next_one = byteAt(at + 2);
            const next_two = byteAt(at + 3);
            const kind = tag & 3;
            const kind_second = second & 3;
            const after = pick(usize, second & 2 == 0, next_one, next_two);
            const tag_next = known(pick(usize, kind_second == 0, second, after));
            const ip_next = known(pick([*]const u8, kind_second == 0, at, at + kind_second + 1));

            const length: usize = tags.first[tag];
            const offset = tags.offset(tag, load(u16, ip + 1));
            if (offset < length) {
                @branchHint(.unlikely);
                return .{ .ip = ip, .op = op };
            }
            const back = op - offset;
            if (@intFromPtr(back) < base) {
                @branchHint(.unlikely);
                return .{ .ip = ip, .op = op };
            }
            const source = pick([*]const u8, kind == 0, ip + 1, back);
            op[0..32].* = @as(V, source[0..32].*);
            if (length > 32) {
                @branchHint(.unlikely);
                op[32..64].* = @as(V, source[32..64].*);
            }
            op += length;

            const length_second: usize = tags.second[second];
            const offset_second = tags.offset(second, load(u16, at + 1));
            if (offset_second < length_second) {
                @branchHint(.unlikely);
                return .{ .ip = at, .op = op };
            }
            const back_second = op - offset_second;
            if (@intFromPtr(back_second) < base) {
                @branchHint(.unlikely);
                return .{ .ip = at, .op = op };
            }
            op[0..32].* = @as(V, back_second[0..32].*);
            if (length_second > 32) {
                @branchHint(.unlikely);
                op[32..64].* = @as(V, back_second[32..64].*);
            }
            op += length_second;
            ip = ip_next;
            tag = tag_next;
        }
        if (@intFromPtr(ip) > ip_last or @intFromPtr(op) > op_last) return .{ .ip = ip, .op = op };
    }
}

/// Takes one element of any kind, or a literal and the copy after it. Stops when the bytes left
/// to read are too few for a loop.
noinline fn one(run: *Run, from: Place) callconv(.c) Place {
    var ip = from.ip;
    var op = from.op;
    if (@intFromPtr(ip) >= @intFromPtr(run.end) or run.readable - ip < Decoder.ahead) {
        run.stop = .end;
        return from;
    }
    // Room for 64 bytes of a literal, and then as many and a pattern.
    if (run.limit - op < roomy) return exact(run, from);
    var tag: usize = ip[0];
    if (tag & 3 == 0) {
        const upper = tag >> 2;
        const extra = upper -| 59;
        const length = if (extra > 0) longLength(ip, extra) else upper + 1;
        ip += 1 + extra;
        // The length itself can pass the end.
        if (length > @intFromPtr(run.end) -| @intFromPtr(ip) or length > run.limit - op) {
            run.literal = length;
            return moreLiteral(run, .{ .ip = ip, .op = op });
        }
        if (extra > 0) {
            @memcpy(op[0..length], ip[0..length]);
            return .{ .ip = ip + length, .op = op + length };
        }
        op[0..64].* = @as(@Vector(64, u8), ip[0..64].*);
        op += length;
        ip += length;
        tag = ip[0];
    }
    var length = (tag >> 2) + 1;
    var offset: usize = load(u16, ip + 1);
    var next = ip + 3;
    switch (tag & 3) {
        1 => {
            length = 4 + (tag >> 2 & 7);
            offset = tag >> 5 << 8 | (offset & 0xff);
            next = ip + 2;
        },
        2 => {},
        // Neither follows a literal often.
        else => return if (ip == from.ip) exact(run, from) else .{ .ip = ip, .op = op },
    }
    if (@intFromPtr(next) > @intFromPtr(run.end) or offset -% 1 >= op - run.base) {
        run.stop = if (@intFromPtr(next) > @intFromPtr(run.end)) .end else .copy;
        return .{ .ip = ip, .op = op };
    }
    const source = op - offset;
    if (offset >= 64) {
        op[0..64].* = @as(@Vector(64, u8), source[0..64].*);
    } else if (offset >= 16) {
        inline for (0..4) |k| op[16 * k ..][0..16].* = @as(@Vector(16, u8), source[16 * k ..][0..16].*);
    } else {
        // Sixteen bytes of the pattern, which goes on after as many whole repeats as they hold.
        const pattern: @Vector(16, u8) = switch (offset) {
            inline 1...15 => |every| blk: {
                comptime var order: [16]i32 = undefined;
                inline for (&order, 0..) |*o, i| o.* = i % every;
                break :blk @shuffle(u8, @as(@Vector(16, u8), source[0..16].*), undefined, order);
            },
            else => unreachable,
        };
        const stride = 16 - 16 % offset;
        const element = load(u32, ip) & 0xff_ffff;
        while (true) {
            // Always 64 bytes, since a loop that ends with the length is mispredicted.
            var done: usize = 0;
            while (done < 64) : (done += stride) op[done..][0..16].* = pattern;
            op += length;
            // Long runs are cut into copies of 64 bytes, and the pattern goes on after whole ones.
            if (next - ip != 3 or length % offset != 0 or run.end - next < 4 or run.limit - op < roomy or load(u32, next) & 0xff_ffff != element) return .{ .ip = next, .op = op };
            ip = next;
            next += 3;
        }
    }
    return .{ .ip = next, .op = op + length };
}

/// The bytes of a literal whose length is in the `extra` bytes after its tag. There are four.
inline fn longLength(ip: [*]const u8, extra: usize) usize {
    const less_one = load(u32, ip + 1) & @as(u32, 0xffff_ffff) >> @intCast(32 - 8 * extra);
    return @as(usize, less_one) +| 1;
}

/// Takes one element where the output has little room left, and writes nothing past it.
noinline fn exact(run: *Run, from: Place) callconv(.c) Place {
    const ip = from.ip;
    const op = from.op;
    const tag: usize = ip[0];
    if (tag & 3 == 0) {
        const extra = (tag >> 2) -| 59;
        run.literal = if (extra > 0) longLength(ip, extra) else (tag >> 2) + 1;
        return moreLiteral(run, .{ .ip = ip + 1 + extra, .op = op });
    }
    const width: usize = switch (tag & 3) {
        1 => 1,
        2 => 2,
        else => 4,
    };
    const length = if (width == 1) 4 + (tag >> 2 & 7) else (tag >> 2) + 1;
    const offset: usize = switch (width) {
        1 => tag >> 5 << 8 | ip[1],
        2 => load(u16, ip + 1),
        else => load(u32, ip + 1),
    };
    if (run.end - ip < 1 + width or length > run.limit - op) {
        run.stop = .end;
        return from;
    }
    if (offset -% 1 >= op - run.base) {
        run.stop = .copy;
        return from;
    }
    // Forward one after the other, since a copy may repeat its own first bytes.
    for (op[0..length], (op - offset)[0..length]) |*to, part| to.* = part;
    return .{ .ip = ip + 1 + width, .op = op + length };
}

/// Moves on in a literal whose tag was read, as far as both ends allow.
noinline fn moreLiteral(run: *Run, from: Place) callconv(.c) Place {
    const count = @min(run.literal, @intFromPtr(run.end) -| @intFromPtr(from.ip), run.limit - from.op);
    @memcpy(from.op[0..count], from.ip[0..count]);
    run.literal -= count;
    if (run.literal > 0) run.stop = .end;
    return .{ .ip = from.ip + count, .op = from.op + count };
}

// --- Encoder ---

/// The most bytes that a block of `size` bytes can take.
pub fn maxEncodedSize(size: usize) usize {
    // A literal of one byte and a copy of five that takes five are the worst that can follow each
    // other. The rest is the length in front, and room to write in whole vectors.
    return 32 + size + size / 6;
}

/// Encodes blocks. It holds a table of 64 KiB between calls, and nothing of a block.
pub const Encoder = struct {
    /// Where in its part of the input each hash was seen last. It begins with a cache line, since
    /// it is cleared for every part.
    table: [table_size]u16 align(64),

    const table_bits = 15;
    const table_size = 1 << table_bits;
    /// The bytes at the end of a part in which no copy starts.
    const margin = 15;

    /// Writes the block of `input` to `output` and returns its length. The input must be shorter
    /// than 4 GiB, and `output` hold `maxEncodedSize` bytes.
    pub fn encode(encoder: *Encoder, input: []const u8, output: []u8) usize {
        std.debug.assert(output.len >= maxEncodedSize(input.len));
        var op = output.ptr;
        var size: u32 = @intCast(input.len);
        while (size >= 0x80) : (size >>= 7) {
            op[0] = @as(u8, @truncate(size)) | 0x80;
            op += 1;
        }
        op[0] = @intCast(size);
        op += 1;
        var left = input;
        while (left.len > 0) {
            const part = left[0..@min(left.len, part_size)];
            // A part of more than half the table's entries takes all of it, which the compiler
            // then knows.
            op = if (part.len > table_size / 2) encoder.encodePart(true, part, op) else encoder.encodePart(false, part, op);
            left = left[part.len..];
        }
        return op - output.ptr;
    }

    noinline fn encodePart(encoder: *Encoder, comptime whole_table: bool, input: []const u8, output: [*]u8) [*]u8 {
        const entries: usize = if (whole_table) table_size else std.math.ceilPowerOfTwoAssert(usize, @max(input.len, 256));
        const table = encoder.table[0..entries];
        bits.fillBytes(std.mem.sliceAsBytes(table), 0);
        // The highest bits of the product depend on every bit of a word, so a smaller table takes
        // fewer of them.
        const unused: u5 = if (whole_table) 32 - table_bits else @intCast(32 - @ctz(entries));
        const base = input.ptr;
        const end = base + input.len;
        var ip = base;
        var op = output;
        // Close to the end nothing is looked for, so that words can be read without a check.
        if (input.len >= margin) {
            const limit = end - margin;
            var next_word = load(u32, ip + 1);
            search: while (true) {
                const start = ip;
                ip += 1;
                // The bytes at `ip`, at least as many as a word has.
                var bytes = load(u64, ip);
                var candidate: [*]const u8 = undefined;
                found: {
                    // Bytes without a match, and 32. Every 32 of them make the steps longer, which
                    // passes over what does not compress.
                    var passed: u32 = 32;
                    if (@intFromPtr(ip) + 16 <= @intFromPtr(limit)) {
                        const at = ip - base;
                        inline for (0..16) |i| {
                            const word: u32 = if (i == 0) next_word else @truncate(bytes);
                            const seen = &table[hash(word, unused)];
                            candidate = base + seen.*;
                            seen.* = @truncate(at + i);
                            if (load(u32, candidate) == word) {
                                @branchHint(.unlikely);
                                op[0] = i << 2;
                                op[1..17].* = @as(@Vector(16, u8), start[0..16].*);
                                op += i + 2;
                                ip += i;
                                break :found;
                            }
                            bytes = if (i % 4 == 3) load(u64, ip + i + 1) else bytes >> 8;
                        }
                        ip += 16;
                        passed += 16;
                    }
                    while (true) {
                        const word: u32 = @truncate(bytes);
                        const step = passed >> 5;
                        passed += step;
                        const next = ip + step;
                        if (@intFromPtr(next) > @intFromPtr(limit)) {
                            @branchHint(.unlikely);
                            ip = start;
                            break :search;
                        }
                        const seen = &table[hash(word, unused)];
                        candidate = base + seen.*;
                        seen.* = @truncate(ip - base);
                        if (load(u32, candidate) == word) {
                            @branchHint(.unlikely);
                            break;
                        }
                        bytes = load(u32, next);
                        ip = next;
                    }
                    op = writeLiteral(op, start, ip - start);
                }
                // One copy, and any that follow it without a literal between them.
                while (true) {
                    const offset = ip - candidate;
                    const length = 4 + matching(candidate + 4, ip + 4, end, &bytes);
                    ip += length;
                    op = writeCopy(op, offset, length);
                    if (@intFromPtr(ip) >= @intFromPtr(limit)) {
                        @branchHint(.unlikely);
                        break :search;
                    }
                    const at = ip - base;
                    table[hash(load(u32, ip - 1), unused)] = @truncate(at - 1);
                    const word: u32 = @truncate(bytes);
                    const seen = &table[hash(word, unused)];
                    candidate = base + seen.*;
                    seen.* = @truncate(at);
                    if (load(u32, candidate) != word) break;
                }
                next_word = @truncate(bytes >> 8);
            }
        }
        if (ip != end) {
            const length = end - ip;
            op = writeLiteralLength(op, length);
            @memcpy(op[0..length], ip[0..length]);
            op += length;
        }
        return op;
    }

    inline fn hash(word: u32, unused: u5) u32 {
        return word *% 0x1e35a7bd >> unused;
    }
};

/// Returns how many bytes from `b` on, up to `end`, are the same as from `a` on. Sets `bytes` to
/// at least five of the bytes after them, unless fewer than eight are left.
inline fn matching(a: [*]const u8, b: [*]const u8, end: [*]const u8, bytes: *u64) usize {
    var length: usize = 0;
    while (@intFromPtr(b) + length + 16 <= @intFromPtr(end)) : (length += 8) {
        const here = load(u64, b + length);
        const different = here ^ load(u64, a + length);
        if (different != 0) {
            const shift = @ctz(different);
            // The next hash waits for this. A load from the place after the match would wait for the
            // place, and one of two that are already under way holds the same bytes.
            const later = load(u64, b + length + 4);
            const from = known(pick(u64, @as(u32, @truncate(different)) == 0, later, here));
            bytes.* = from >> @as(u6, @intCast(shift & 24));
            return length + (shift >> 3);
        }
    }
    while (@intFromPtr(b) + length < @intFromPtr(end) and a[length] == b[length]) length += 1;
    if (@intFromPtr(b) + length + 8 <= @intFromPtr(end)) bytes.* = load(u64, b + length);
    return length;
}

/// Writes a literal that ends at least `Encoder.margin` bytes before the end of the input, since
/// it is read in whole vectors.
inline fn writeLiteral(output: [*]u8, from: [*]const u8, length: usize) [*]u8 {
    const op = writeLiteralLength(output, length);
    var done: usize = 0;
    while (true) {
        op[done..][0..16].* = @as(@Vector(16, u8), from[done..][0..16].*);
        done += 16;
        if (done >= length) return op + length;
    }
}

inline fn writeLiteralLength(output: [*]u8, length: usize) [*]u8 {
    const less_one = length - 1;
    if (less_one < 60) {
        output[0] = @intCast(less_one << 2);
        return output + 1;
    }
    // A part has at most 64 KiB, so two bytes are enough.
    const extra: usize = if (less_one < 1 << 8) 1 else 2;
    output[0] = @intCast((59 + extra) << 2);
    std.mem.writeInt(u16, output[1..3], @intCast(less_one), .little);
    return output + 1 + extra;
}

inline fn writeCopy(output: [*]u8, offset: usize, length: usize) [*]u8 {
    var op = output;
    var left = length;
    if (left >= 12) {
        @branchHint(.unpredictable);
        // The last copy keeps at least four bytes, for which the shortest form may do.
        while (left >= 68) : (left -= 64) op = writeFarCopy(op, offset, 64);
        if (left > 64) {
            op = writeFarCopy(op, offset, 60);
            left -= 60;
        }
        if (left >= 12) return writeFarCopy(op, offset, left);
    }
    const near = offset < 2048;
    // Both forms have the length and then the offset. The shorter one has the upper bits of the
    // offset in the tag, and its third byte does not count.
    const one_byte = (offset >> 8 << 5) + ((left - 4) << 2) + 1;
    const two_bytes = ((left - 1) << 2) + 2;
    std.mem.writeInt(u32, op[0..4], @intCast((offset << 8) + pick(usize, near, one_byte, two_bytes)), .little);
    return op + 3 - @intFromBool(near);
}

/// Writes a copy of at most 64 bytes with an offset of two bytes.
inline fn writeFarCopy(output: [*]u8, offset: usize, length: usize) [*]u8 {
    std.mem.writeInt(u32, output[0..4], @intCast((length - 1) << 2 | 2 | offset << 8), .little);
    return output + 3;
}

// --- Window ---

const WindowError = error{ CorruptCompressedData, DecompressedSizeMismatch, Truncated, OutOfMemory };

const WindowBuffer = std.array_list.Aligned(u8, .@"16");

/// Bytes that a window holds, and those of a block that Snappy's encoders compress alone. The
/// window has room for one block, and for what a step of decoding takes from the one before.
pub const window_capacity = 96 * 1024;
const part_size = 64 * 1024;

/// The most output of an element that is not a literal, which a part is never cut in.
const longest_copy = 64;

/// The stored bytes of a page.
pub const WindowSource = struct {
    context: *anyopaque,
    /// Returns `size` bytes from `offset` in the page on, or as many as it can hold, which is
    /// more than `Decoder.ahead`, or null when they cannot be read. They stay valid until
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
    decoder: Decoder = .{},
    /// Whether copies cross blocks, so that the last 64 KiB stay when the part moves.
    slides: bool,

    pub fn init(source: WindowSource, stored_size: usize, size: usize, slides: bool) WindowError!Window {
        const front = source.read(source.context, 0, @min(stored_size, 5)) orelse return error.Truncated;
        const head = header(front) orelse return error.CorruptCompressedData;
        if (head.size != size) return error.DecompressedSizeMismatch;
        return .{ .size = size, .stored_size = stored_size, .first = head.first, .stored = head.first, .slides = slides };
    }

    /// Makes `buffer` hold the body from `from` to `from + count`, or to its end. No later call
    /// may ask for bytes before `from`. The buffer grows when it has not the room.
    pub fn reach(window: *Window, allocator: std.mem.Allocator, buffer: *WindowBuffer, source: WindowSource, from: usize, count: usize) WindowError!void {
        const until = @min(from +| count, window.size);
        if (until <= window.end) return;
        std.debug.assert(from >= window.start);
        const behind = if (window.slides) window.end -| part_size else std.mem.alignBackward(usize, window.end, part_size);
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
        const end = std.mem.alignBackward(usize, kept + bytes.len, part_size);
        const limit = if (!window.slides and end >= until and end -| window.end >= bytes.len / 2) end - kept else bytes.len;
        if (!try window.extend(bytes[0..limit], source)) try window.restart(allocator, buffer, source);
        if (until > window.end) return error.CorruptCompressedData;
    }

    /// The bytes from `from` on that `buffer` holds. They stay until the window moves.
    pub fn held(window: *const Window, buffer: *const WindowBuffer, from: usize) []const u8 {
        return buffer.allocatedSlice()[from - window.start .. window.end - window.start];
    }

    /// Decompresses the rest of the body and checks that the page ends with it.
    pub fn finish(window: *Window, allocator: std.mem.Allocator, buffer: *WindowBuffer, source: WindowSource) WindowError!void {
        while (window.end < window.size) try window.reach(allocator, buffer, source, window.end, 1);
        if (window.stored != window.stored_size or !window.decoder.isDone()) return error.CorruptCompressedData;
    }

    /// Fills `bytes` from the end of the part on. Returns false at a copy from before the part.
    fn extend(window: *Window, bytes: []u8, source: WindowSource) WindowError!bool {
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
    fn restart(window: *Window, allocator: std.mem.Allocator, buffer: *WindowBuffer, source: WindowSource) WindowError!void {
        buffer.clearAndFree(allocator);
        try buffer.ensureTotalCapacityPrecise(allocator, window.size);
        window.* = .{ .size = window.size, .stored_size = window.stored_size, .first = window.first, .stored = window.first, .slides = true };
        _ = try window.extend(buffer.allocatedSlice(), source);
    }
};

// --- Bytes and registers ---

/// Reads a number by one load. Zig 0.17 reads the bytes of a `std.mem.readInt` one by one where
/// something else reads one of them too.
inline fn load(comptime T: type, from: [*]const u8) T {
    return std.mem.littleToNative(T, @as(*align(1) const T, @ptrCast(from)).*);
}

/// Picks without a branch.
inline fn pick(comptime T: type, condition: bool, yes: T, no: T) T {
    if (condition) {
        @branchHint(.unpredictable);
        return yes;
    }
    return no;
}

/// A byte in a register of its own, which needs no extension later.
inline fn byteAt(from: [*]const u8) usize {
    return known(@as(usize, from[0]));
}

/// The same value, about which the compiler assumes nothing. It would put parts of the work
/// behind it elsewhere, or do them twice.
inline fn known(value: anytype) @TypeOf(value) {
    if (builtin.zig_backend != .stage2_llvm) return value;
    return asm (""
        : [out] "=r" (-> @TypeOf(value)),
        : [in] "0" (value),
    );
}

// --- Tests ---

test "[unit] - [snappy]: decodes literals and every copy tag" {
    var out: [65]u8 = undefined;
    try decode(&.{0}, out[0..0]);
    try decode(&.{ 9, 8, 'a', 'b', 'c', 9, 3 }, out[0..9]);
    try std.testing.expectEqualStrings("abcabcabc", out[0..9]);
    try decode(&.{ 65, 0, 'x', 254, 1, 0 }, &out);
    try std.testing.expectEqualStrings(&@as([65]u8, @splat('x')), &out);
    try decode(&.{ 6, 8, 'a', 'b', 'c', 11, 3, 0, 0, 0 }, out[0..6]);
    try std.testing.expectEqualStrings("abcabc", out[0..6]);

    for (1..5) |width| {
        var encoded: [70]u8 = @splat(0);
        encoded[0] = 64;
        encoded[1] = @intCast((59 + width) << 2);
        encoded[2] = 63;
        @memset(encoded[2 + width ..][0..64], 'y');
        try decode(encoded[0 .. 2 + width + 64], out[0..64]);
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
            try decode(encoded[0..pos], out[0..total]);
            for (out[0..total], 0..) |byte, i| try std.testing.expectEqual(@as(u8, @intCast(i % offset)), byte);
        }
    }
}

test "[failure] - [snappy]: rejects truncation, invalid offsets, and size mismatches" {
    var out: [9]u8 = undefined;
    const valid = [_]u8{ 9, 8, 'a', 'b', 'c', 9, 3 };
    for (0..valid.len) |end| {
        try std.testing.expectError(error.CorruptCompressedData, decode(valid[0..end], &out));
    }
    for ([_][]const u8{
        &.{ 1, 1, 0 },                        &.{ 1, 2, 1, 0 },    &.{ 1, 3, 1, 0, 0, 0 },
        &.{ 1, 240 },                         &.{ 1, 0 },          &.{ 1, 4, 'a', 'b' },
        &.{ 0xff, 0xff, 0xff, 0xff, 0x10 },   &.{ 1, 3, 1, 0, 0 }, &.{ 1, 254, 1 },
        &.{ 1, 252, 0xff, 0xff, 0xff, 0xff },
    }) |bytes| try std.testing.expectError(error.CorruptCompressedData, decode(bytes, out[0..1]));
    try std.testing.expectError(error.DecompressedSizeMismatch, decode(&.{0}, out[0..1]));
    try std.testing.expectError(error.CorruptCompressedData, decode(&.{ 0, 0, 'x' }, out[0..0]));
}

test "[failure] - [snappy]: rejects a block that ends in the length of a literal" {
    const gpa = std.testing.allocator;
    // Room for any length that three bytes from after the block could give.
    const output = try gpa.alloc(u8, 1 << 24);
    defer gpa.free(output);
    for ([_][]const u8{ &.{}, &.{0}, &.{ 0xff, 0xff } }) |length| {
        for (60 + length.len..64) |upper| {
            var block: [8]u8 = undefined;
            block[0..5].* = .{ 0x80, 0x80, 0x80, 0x08, @intCast(upper << 2) };
            @memcpy(block[5..][0..length.len], length);
            try std.testing.expectError(error.CorruptCompressedData, decode(block[0 .. 5 + length.len], output));
        }
    }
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
    try decode(encoded, out);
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
        decode(input[0..random.uintAtMost(usize, input.len)], guarded[1..][0..len]) catch |err| {
            try std.testing.expect(err == error.CorruptCompressedData or err == error.DecompressedSizeMismatch);
        };
        try std.testing.expectEqual(@as(u8, 0xa5), guarded[0]);
        for (guarded[len + 1 ..]) |byte| try std.testing.expectEqual(@as(u8, 0xa5), byte);
    }
}

/// Decodes `elements` one byte after the other, as the format describes them. Null when that fails.
fn expand(elements: []const u8, output: []u8) ?usize {
    var i: usize = 0;
    var n: usize = 0;
    while (i < elements.len) {
        const tag: usize = elements[i];
        const extra = if (tag & 3 == 0) (tag >> 2) -| 59 else ([4]usize{ 0, 1, 2, 4 })[tag & 3];
        if (elements.len - i - 1 < extra) return null;
        var number: usize = 0;
        for (elements[i + 1 ..][0..extra], 0..) |part, k| number |= @as(usize, part) << @intCast(8 * k);
        i += 1 + extra;
        var length = (tag >> 2) + 1;
        if (tag & 3 == 0) {
            if (extra > 0) length = number + 1;
            if (length > elements.len - i or length > output.len - n) return null;
            for (output[n..][0..length], elements[i..][0..length]) |*to, from| to.* = from;
            i += length;
        } else {
            if (tag & 3 == 1) {
                length = 4 + (tag >> 2 & 7);
                number |= tag >> 5 << 8;
            }
            if (number == 0 or number > n or length > output.len - n) return null;
            for (n..n + length) |k| output[k] = output[k - number];
        }
        n += length;
    }
    return n;
}

/// Memory between two pages that nothing may touch, so that the first access past it is found.
const Fence = struct {
    pages: []align(std.heap.page_size_min) u8,

    const page = std.heap.page_size_max;

    fn init(size: usize) !Fence {
        if (builtin.os.tag != .linux) return error.SkipZigTest;
        const pages = try std.heap.page_allocator.alignedAlloc(u8, .fromByteUnits(std.heap.page_size_min), std.mem.alignForward(usize, size, page) + 2 * page);
        const fence: Fence = .{ .pages = pages };
        try fence.protect(.{});
        return fence;
    }

    fn deinit(fence: Fence) void {
        fence.protect(.{ .READ = true, .WRITE = true }) catch unreachable;
        std.heap.page_allocator.free(fence.pages);
    }

    fn protect(fence: Fence, access: std.os.linux.PROT) !void {
        for ([_]usize{ 0, fence.pages.len - page }) |at| {
            if (std.os.linux.mprotect(fence.pages.ptr + at, page, access) != 0) return error.Unexpected;
        }
    }

    /// `size` bytes that end where the memory does.
    fn last(fence: Fence, size: usize) []u8 {
        return fence.pages[fence.pages.len - page - size ..][0..size];
    }
};

/// Appends an element of a random kind, with `size` for the bytes of the output so far.
fn appendElement(gpa: std.mem.Allocator, random: std.Random, elements: *std.ArrayList(u8), size: *usize) !void {
    const long = random.uintLessThan(u8, 8) == 0;
    if (size.* == 0 or random.uintLessThan(u8, 5) < 2) {
        const length = random.intRangeAtMost(usize, 1, if (long) 300 else 12);
        if (length > 60) try elements.appendSlice(gpa, &.{ 61 << 2, @truncate(length - 1), @intCast(length - 1 >> 8) }) else try elements.append(gpa, @intCast(length - 1 << 2));
        random.bytes(try elements.addManyAsSlice(gpa, length));
        size.* += length;
        return;
    }
    const offset = random.intRangeAtMost(u32, 1, @intCast(@min(size.*, ([_]usize{ 8, 40, 2047, 65535, 1 << 20 })[random.uintLessThan(usize, 5)])));
    // A run, which encoders cut into the same copy again and again.
    if (offset < 65536 and random.uintLessThan(u8, 40) == 0) for (0..random.uintLessThan(usize, 9)) |_| {
        try elements.appendSlice(gpa, &.{ 63 << 2 | 2, @truncate(offset), @truncate(offset >> 8) });
        size.* += 64;
    };
    const length = random.intRangeAtMost(u8, 4, if (long) 64 else 11);
    if (offset < 2048 and length < 12) {
        try elements.appendSlice(gpa, &.{ @intCast(offset >> 8 << 5 | length - 4 << 2 | 1), @truncate(offset) });
    } else if (offset < 65536 and random.uintLessThan(u8, 20) > 0) {
        try elements.appendSlice(gpa, &.{ (length - 1) << 2 | 2, @truncate(offset), @truncate(offset >> 8) });
    } else try elements.appendSlice(gpa, &.{ (length - 1) << 2 | 3, @truncate(offset), @truncate(offset >> 8), @truncate(offset >> 16), 0 });
    size.* += length;
}

/// Decodes `elements` with cuts at random places of the input and the output. Returns whether they
/// fill the output.
fn decodeCut(random: std.Random, elements: []const u8, output: []u8) bool {
    var decoder: Decoder = .{ .until_survey = random.uintLessThan(usize, 3000) };
    var from: usize = 0;
    var at: usize = 0;
    var limit: usize = 0;
    var wanted: usize = 0;
    while (true) {
        const input = elements[from..@min(elements.len, from + wanted)];
        const last = from + input.len == elements.len;
        const part = decoder.decode(input, last, output[0..limit], at);
        if (part.bad_copy or part.read > input.len or part.end > limit) return false;
        if (part.read == 0 and part.end == at) {
            if (last and limit == output.len) return at == output.len and input.len == 0 and decoder.isDone();
            wanted += Decoder.ahead;
            limit = @min(output.len, limit + random.intRangeAtMost(usize, 1, 5000));
        }
        from += part.read;
        at = part.end;
    }
}

test "[property] - [snappy]: elements of every kind decode as the format describes them" {
    const gpa = std.testing.allocator;
    var prng: std.Random.DefaultPrng = .init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    const most = 12_000;
    const in: Fence = try .init(2 * most);
    defer in.deinit();
    const out: Fence = try .init(2 * most);
    defer out.deinit();
    const room = try gpa.alloc(u8, 2 * most);
    defer gpa.free(room);
    var elements: std.ArrayList(u8) = .empty;
    defer elements.deinit(gpa);
    for (0..100) |round| {
        elements.clearRetainingCapacity();
        var size: usize = 0;
        const target = random.uintLessThan(usize, if (round % 10 > 0) 1000 else most);
        while (size < target) try appendElement(gpa, random, &elements, &size);
        for (0..3) |damage| {
            const input = in.last(elements.items.len);
            @memcpy(input, elements.items);
            if (input.len > 0) for (0..damage) |_| {
                input[random.uintLessThan(usize, input.len)] = random.int(u8);
            };
            const expected = room[0..size];
            const valid = expand(input, expected) == size;
            const output = out.last(size);
            var decoder: Decoder = .{};
            const part = decoder.decode(input, true, output, 0);
            try std.testing.expectEqual(valid, decoder.isDone() and part.read == input.len and part.end == size);
            if (valid) try std.testing.expectEqualSlices(u8, expected, output);
            try std.testing.expectEqual(valid, decodeCut(random, input, output));
            if (valid) try std.testing.expectEqualSlices(u8, expected, output);
        }
    }
}

test "[edge] - [snappy]: a run of equal copies ends with its block" {
    var elements: [2 + 3 * 100]u8 = undefined;
    elements[0..2].* = .{ 0, 'z' };
    for (0..100) |i| elements[2 + 3 * i ..][0..3].* = .{ 63 << 2 | 2, 1, 0 };
    const in: Fence = try .init(elements.len);
    defer in.deinit();
    const input = in.last(elements.len);
    @memcpy(input, &elements);
    // With and without room to write past the run.
    var output: [1 + 64 * 100 + 200]u8 = undefined;
    for ([_]usize{ 1 + 64 * 100, output.len }) |room| {
        var decoder: Decoder = .{};
        const part = decoder.decode(input, true, output[0..room], 0);
        try std.testing.expectEqual(Decoder.Part{ .read = input.len, .end = 1 + 64 * 100, .bad_copy = false }, part);
        for (output[0..part.end]) |byte| try std.testing.expectEqual('z', byte);
    }
}

test "[unit] - [snappy encoder]: writes literals, short and far copies, and runs" {
    const encoder = try std.testing.allocator.create(Encoder);
    defer std.testing.allocator.destroy(encoder);
    var output: [maxEncodedSize(3000)]u8 = undefined;
    var input: [3000]u8 = @splat('x');
    for ([_]struct { []const u8, []const u8 }{
        .{ "", &.{0} },
        // Too short to look for a copy.
        .{ "aaaaaaaaaaaaaa", &.{ 14, 13 << 2, 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a' } },
        .{ input[0..40], &.{ 40, 0, 'x', 38 << 2 | 2, 1, 0 } },
        // The last copy of a run keeps at least four bytes.
        .{ input[0..66], &.{ 66, 0, 'x', 59 << 2 | 2, 1, 0, 1 << 2 | 1, 1 } },
        .{ input[0..70], &.{ 70, 0, 'x', 63 << 2 | 2, 1, 0, 1 << 2 | 1, 1 } },
    }) |case| try std.testing.expectEqualSlices(u8, case[1], output[0..encoder.encode(case[0], &output)]);

    // Eight bytes that come again, once near enough for the short form and once not.
    input[4..12].* = "ABCDEFGH".*;
    for ([_]usize{ 2047, 2048 }, [_][]const u8{ &.{ 7 << 5 | 4 << 2 | 1, 0xff }, &.{ 7 << 2 | 2, 0x00, 0x08 } }) |offset, copy| {
        const whole = input[0 .. 4 + offset + 28];
        whole[4 + offset ..][0..28].* = "ABCDEFGH01234567890123456789".*;
        const block = output[0..encoder.encode(whole, &output)];
        try std.testing.expectEqualSlices(u8, copy, block[block.len - 21 - copy.len ..][0..copy.len]);
        @memset(whole[12..], 'x');
    }
}

test "[edge] - [snappy encoder]: a table of any size tells words apart by their highest bits" {
    // The bits of a product that tables of 256, 4096, and 32768 entries leave out.
    for ([_]u5{ 24, 20, 17 }) |unused| {
        var seen: [1 << 15]bool = @splat(false);
        for (0..128) |i| {
            const place = &seen[Encoder.hash(@as(u32, @intCast(i)) << 25, unused)];
            try std.testing.expect(!place.*);
            place.* = true;
        }
    }
}

test "[property] - [snappy encoder]: blocks decode to their input at every size" {
    const gpa = std.testing.allocator;
    var prng: std.Random.DefaultPrng = .init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    const encoder = try gpa.create(Encoder);
    defer gpa.destroy(encoder);
    const sizes = [_]usize{ 0, 1, 14, 15, 16, 31, 32, 255, 256, 257, 16_384, 16_385, 65_535, 65_536, 65_537, 65_550, 140_000 };
    for (sizes, 0..) |size, round| {
        const input = try gpa.alloc(u8, size);
        defer gpa.free(input);
        // Noise, numbers that count up, and words, so that nothing, a few bytes, or most of it repeats.
        for (input, 0..) |*to, i| to.* = switch ((round + i / 5000) % 3) {
            0 => random.int(u8),
            1 => if (i % 8 < 2) @truncate(i / 8 >> @intCast(8 * (i % 8))) else 0,
            else => "the quick brown fox "[(i + i / 37) % 20],
        };
        const output = try gpa.alloc(u8, maxEncodedSize(size));
        defer gpa.free(output);
        const block = output[0..encoder.encode(input, output)];
        const back = try gpa.alloc(u8, size);
        defer gpa.free(back);
        try decode(block, back);
        try std.testing.expectEqualSlices(u8, input, back);
        try std.testing.expectEqual(size, expand(block[header(block).?.first..], back).?);
    }
}

const TestSource = struct {
    bytes: []const u8,
    /// Bytes of a read at most, and how many of `bytes` can be read.
    piece: usize,
    readable: usize,

    fn source(from: *TestSource) WindowSource {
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
    const encoder = try gpa.create(Encoder);
    defer gpa.destroy(encoder);
    const room = try gpa.alloc(u8, maxEncodedSize(raw.len));
    defer gpa.free(room);
    return gpa.dupe(u8, room[0..encoder.encode(raw, room)]);
}

/// Reads the body of `stored` in steps of random sizes and checks each against `raw`. Returns
/// whether the page was decompressed whole.
fn expectBody(random: std.Random, stored: []const u8, raw: []const u8, slides: bool) !bool {
    const gpa = std.testing.allocator;
    const least = Decoder.ahead + 1;
    var from: TestSource = .{ .bytes = stored, .piece = random.intRangeAtMost(usize, least, stored.len + least), .readable = stored.len };
    var buffer: WindowBuffer = .empty;
    defer buffer.deinit(gpa);
    try buffer.ensureTotalCapacityPrecise(gpa, @min(raw.len, window_capacity));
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
        try std.testing.expectEqual(offset > part_size, try expectBody(prng.random(), stored.items, raw.items, true));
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
        var buffer: WindowBuffer = .empty;
        defer buffer.deinit(gpa);
        try buffer.ensureTotalCapacityPrecise(gpa, 200_000);
        var window = Window.init(from.source(), size, raw.len, round % 3 == 0) catch continue;
        // Whatever is wrong with it, the page is not all there.
        if (window.finish(gpa, &buffer, from.source())) |_| return error.TestUnexpectedResult else |_| {}
    }
}
