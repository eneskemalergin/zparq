//! Value kernels of page decoding: dictionary gathers, BYTE_STREAM_SPLIT
//! scatters, and the expansion of dense values into spaced slots, each over a
//! validity range of the batch.

const std = @import("std");

const bits = @import("bits.zig");
const dictionary = @import("encoding/dictionary.zig");
const rle = @import("rle.zig");

const Error = @import("decode.zig").Error;
/// Indices decoded per call of the index decoder. The gather reads them from a
/// stack buffer of this size, so no array of the step's indices is built.
const index_block = dictionary.index_block;

pub const BitRange = struct {
    bits: []const u8,
    start: usize,
    len: usize,

    pub fn get(range: BitRange, i: usize) bool {
        return bits.get(range.bits, range.start + i);
    }
};

pub fn lowMask(len: usize) u64 {
    return if (len >= 64) std.math.maxInt(u64) else (@as(u64, 1) << @intCast(len)) - 1;
}

/// Writes BYTE_STREAM_SPLIT values into the slots of `region`. Lane `b` of
/// the page is the `total` bytes at `b * total`, and this step's present values
/// start at `base` within each lane. A null slot takes zero bytes.
pub fn splitStreams(comptime width: usize, region: []u8, body: []const u8, total: usize, base: usize, present: usize, validity: ?BitRange) void {
    const Slot = [width]u8;
    const out: []Slot = @as([*]Slot, @ptrCast(region.ptr))[0 .. region.len / width];
    const range = validity orelse return joinLanes(width, out[0..present], body, total, base);
    var dense: [64]Slot = undefined;
    var at = base;
    var i: usize = 0;
    while (i < out.len) : (i += 64) {
        const slots = out[i..][0..@min(64, out.len - i)];
        const word = bits.load64(range.bits, range.start + i) & lowMask(slots.len);
        const count = @popCount(word);
        if (count == slots.len) {
            joinLanes(width, slots, body, total, at);
        } else {
            joinLanes(width, dense[0..count], body, total, at);
            scatterWord(width, slots, dense[0..count], word);
        }
        at += count;
    }
    std.debug.assert(at == base + present);
}

/// Puts the bytes of each value together, which lie at `at` and after in the lanes.
fn joinLanes(comptime width: usize, out: [][width]u8, body: []const u8, total: usize, at: usize) void {
    const block = 16;
    var i: usize = 0;
    if (width == 2 or width == 4 or width == 8) while (i + block <= out.len) : (i += block) {
        const Lane = @Vector(block, u8);
        var lanes: [width]Lane = undefined;
        // Loaded and stored as vectors. Of arrays the compiler makes moves of single bytes.
        inline for (&lanes, 0..) |*lane, b| lane.* = bits.loadAs(Lane, body[b * total + at + i ..][0..block]);
        // Zipping each lane with the one half of all lanes away, as often as the width can be
        // halved, leaves the bytes of the values in their order.
        inline for (0..comptime std.math.log2(width)) |_| {
            const before = lanes;
            inline for (0..width / 2) |b| {
                lanes[2 * b] = @shuffle(u8, before[b], before[b + width / 2], zipped(0));
                lanes[2 * b + 1] = @shuffle(u8, before[b], before[b + width / 2], zipped(block / 2));
            }
        }
        inline for (lanes, 0..) |lane, b| bits.storeAs(Lane, std.mem.sliceAsBytes(out[i..][0..block])[b * block ..][0..block], lane);
    };
    for (0..width) |b| {
        const lane = body[b * total + at ..][0..out.len];
        for (out[i..], lane[i..]) |*slot, byte| slot[b] = byte;
    }
}

/// The places that zip eight bytes from `first` on of two vectors: one of each in turn.
fn zipped(comptime first: i32) [16]i32 {
    var places: [16]i32 = undefined;
    for (0..8) |k| {
        places[2 * k] = first + k;
        places[2 * k + 1] = ~(first + @as(i32, k));
    }
    return places;
}

/// `splitStreams` for any width, one slot at a time. Kept as the reference
/// for the fixed-width forms.
pub fn splitStreamsAny(width: usize, region: []u8, body: []const u8, total: usize, base: usize, present: usize, validity: ?BitRange) void {
    var dense: usize = 0;
    for (0..region.len / width) |i| {
        const slot = region[i * width ..][0..width];
        if (validity == null or validity.?.get(i)) {
            for (slot, 0..) |*byte, lane| byte.* = body[lane * total + base + dense];
            dense += 1;
        } else {
            @memset(slot, 0);
        }
    }
    std.debug.assert(dense == present);
}

/// Copies `dense`, the present values of a `width`-byte type in order, into
/// their slots of `region`, and zeroes the slots that `validity` marks null.
/// Without `validity` every slot is present and `region` takes `dense` as is.
pub fn scatterFixed(width: usize, region: []u8, dense: []const u8, validity: ?BitRange) void {
    const range = validity orelse return @memcpy(region, dense);
    switch (width) {
        4 => scatterWidth(4, region, dense, range),
        8 => scatterWidth(8, region, dense, range),
        12 => scatterWidth(12, region, dense, range),
        else => scatterAny(width, region, dense, range),
    }
}

pub fn scatterWidth(comptime width: usize, region: []u8, dense: []const u8, validity: BitRange) void {
    const Slot = [width]u8;
    const out: []Slot = @as([*]Slot, @ptrCast(region.ptr))[0 .. region.len / width];
    const in: []const Slot = @as([*]const Slot, @ptrCast(dense.ptr))[0 .. dense.len / width];
    var k: usize = 0;
    var i: usize = 0;
    while (i < out.len) : (i += 64) {
        const slots = out[i..][0..@min(64, out.len - i)];
        const word = bits.load64(validity.bits, validity.start + i) & lowMask(slots.len);
        const count = @popCount(word);
        if (count == slots.len) @memcpy(slots, in[k..][0..count]) else scatterWord(width, slots, in[k..][0..count], word);
        k += count;
    }
}

/// Writes the values of `dense` to the slots that `word` marks, bit `i` for slot `i`, and zeroes
/// the others. Every slot reads a value, and a null one keeps none of its bytes, so that nothing
/// depends on where the nulls are.
fn scatterWord(comptime width: usize, slots: [][width]u8, dense: []const [width]u8, word: u64) void {
    if (dense.len == 0) return bits.fillBytes(std.mem.sliceAsBytes(slots), 0);
    var k: usize = 0;
    var w = word;
    for (slots) |*slot| {
        const bit: u8 = @truncate(w & 1);
        slot.* = masked(width, dense[@min(k, dense.len - 1)], bit);
        k += bit;
        w >>= 1;
    }
}

/// `entry` if `bit` is 1, and zeros if it is 0. A value that fills a register is masked as a number.
inline fn masked(comptime width: usize, entry: [width]u8, bit: u8) [width]u8 {
    if (width == 4 or width == 8) {
        const Word = @Int(.unsigned, width * 8);
        return @bitCast(@as(Word, @bitCast(entry)) & (@as(Word, 0) -% bit));
    }
    return @as(@Vector(width, u8), entry) & @as(@Vector(width, u8), @splat(@as(u8, 0) -% bit));
}

pub fn scatterAny(width: usize, region: []u8, dense: []const u8, validity: BitRange) void {
    var k: usize = 0;
    for (0..validity.len) |i| {
        const slot = region[i * width ..][0..width];
        if (validity.get(i)) {
            @memcpy(slot, dense[k * width ..][0..width]);
            k += 1;
        } else {
            @memset(slot, 0);
        }
    }
}

/// Gathers the dictionary entries of `width` bytes for `present` indices into
/// the slots of `region`, one validity word (64 slots) at a time.
pub fn gatherChunks(comptime width: usize, region: []u8, dict: []const u8, dict_count: usize, decoder: *rle.Decoder, present: usize, validity: ?BitRange) Error!void {
    const Slot = [width]u8;
    const out: []Slot = @as([*]Slot, @ptrCast(region.ptr))[0 .. region.len / width];
    const entries: [*]const Slot = @ptrCast(dict.ptr);
    // Decoded indices are buf[pos..have]. Every index stored in `buf` was
    // checked against `dict_count`. The slot at `have` is kept at zero, so the
    // branch-free gather below may read it; no other slot is read before it is
    // written, so the buffer is not zeroed on each call.
    var buf: [index_block + 1]u32 = undefined;
    var pos: usize = 0;
    var have: usize = 0;
    buf[have] = 0;
    var undecoded = present;
    var i: usize = 0;
    while (i < out.len) {
        const take = @min(64, out.len - i);
        const full = lowMask(take);
        const mask = if (validity) |range| bits.load64(range.bits, range.start + i) & full else full;
        const n: usize = @popCount(mask);
        if (have - pos < n) {
            // Keep the indices left over, and decode a block after them.
            std.mem.copyForwards(u32, buf[0 .. have - pos], buf[pos..have]);
            have -= pos;
            pos = 0;
            const block = @min(index_block - have, undecoded);
            try decoder.decode(u32, buf[have..][0..block]);
            if (dictionary.maxIndex(buf[have..][0..block]) >= dict_count) return error.CorruptPage;
            have += block;
            buf[have] = 0;
            undecoded -= block;
            if (have < n) return error.CorruptPage;
        }
        const chunk = out[i..][0..take];
        if (mask == full) {
            for (chunk, buf[pos..][0..take]) |*slot, index| slot.* = entries[index];
        } else if (mask == 0) {
            bits.fillBytes(std.mem.sliceAsBytes(chunk), 0);
        } else {
            // Every slot reads an entry, as in `scatterWord`.
            var k: usize = pos;
            var w = mask;
            for (chunk) |*slot| {
                const bit: u8 = @truncate(w & 1);
                slot.* = masked(width, entries[buf[k]], bit);
                k += bit;
                w >>= 1;
            }
        }
        pos += n;
        i += take;
    }
}

/// Writes `entry` to every slot. Widths of 4 and 8 bytes store eight slots at
/// a time; the slots are not aligned to their width.
pub fn fillSlots(comptime width: usize, slots: [][width]u8, entry: [width]u8) void {
    const count = slots.len;
    var i: usize = 0;
    if (width == 4 or width == 8) {
        const Word = @Int(.unsigned, width * 8);
        const Lanes = @Vector(8, Word);
        const splat: Lanes = @splat(@bitCast(entry));
        const base: [*]u8 = @ptrCast(slots.ptr);
        while (i + 8 <= count) : (i += 8) {
            const lanes: *align(1) Lanes = @ptrCast(base + i * width);
            lanes.* = splat;
        }
    }
    while (i < count) : (i += 1) slots[i] = entry;
}

/// Gathers the dictionary entries of `width` bytes for the next `present`
/// indices into the slots of `region`, for a column without nulls. A run of
/// one repeated index checks its index once and fills its slots with one
/// entry; the other indices decode in blocks.
pub fn gatherDense(comptime width: usize, region: []u8, dict: []const u8, dict_count: usize, decoder: *rle.Decoder, present: usize) Error!void {
    const Slot = [width]u8;
    const out: []Slot = @as([*]Slot, @ptrCast(region.ptr))[0..present];
    const entries: [*]const Slot = @ptrCast(dict.ptr);
    // A 7-byte entry is moved as one 8-byte word, which writes the first byte of the
    // next slot: that slot is written after it, so the byte is overwritten. The
    // column's last slot has no next slot, so it takes the exact 7-byte copy.
    const word_moves = width == 7 and dict.len > dict_count * width;
    var buf: [index_block]u32 = undefined;
    var i: usize = 0;
    while (i < present) {
        if (try decoder.takeRepeated(present - i)) |run| {
            if (run.value >= dict_count) return error.CorruptPage;
            fillSlots(width, out[i..][0..run.count], entries[run.value]);
            i += run.count;
        } else {
            const take = @min(index_block, present - i);
            try decoder.decode(u32, buf[0..take]);
            if (dictionary.maxIndex(buf[0..take]) >= dict_count) return error.CorruptPage;
            const moves = if (word_moves) (if (i + take == present) take - 1 else take) else 0;
            for (buf[0..moves], i..) |index, slot| {
                const word = std.mem.readInt(u64, dict[@as(usize, index) * width ..][0..8], .little);
                std.mem.writeInt(u64, region[slot * width ..][0..8], word, .little);
            }
            for (out[i + moves ..][0 .. take - moves], buf[moves..take]) |*slot, index| slot.* = entries[index];
            i += take;
        }
    }
}

/// Moves dense byte-array end offsets to their slots. A null slot ends where
/// the previous slot ends, so every slot ends with the last value up to it.
pub fn expandEnds(ends: []u32, present: usize, previous_end: u32, validity: BitRange) void {
    var dense = present;
    var end = validity.len;
    while (end > 0) {
        const count = if (end % 64 == 0) 64 else end % 64;
        end -= count;
        const word = bits.load64(validity.bits, validity.start + end);
        var i = count;
        while (i > 0) {
            i -= 1;
            ends[end + i] = if (dense > 0) ends[dense - 1] else previous_end;
            dense -= @as(u1, @truncate(word >> @intCast(i)));
        }
    }
}

/// Moves dense boolean bits starting at bit `base` to their slots.
pub fn expandBits(values_bits: []u8, base: usize, slots: usize, present: usize, validity: BitRange) void {
    var dense = present;
    var end = slots;
    while (end > 0) {
        const count = @min(64, end);
        const start = end - count;
        const mask = bits.load64(validity.bits, validity.start + start) & lowMask(count);
        dense -= @popCount(mask);
        var input = bits.load64(values_bits, base + dense);
        var output: u64 = 0;
        if (mask == lowMask(count)) {
            output = input;
        } else {
            var remaining = mask;
            while (remaining != 0) {
                const position: u6 = @intCast(@ctz(remaining));
                output |= (input & 1) << position;
                input >>= 1;
                remaining &= remaining - 1;
            }
        }
        bits.store(values_bits, base + start, output, count);
        end = start;
    }
}
