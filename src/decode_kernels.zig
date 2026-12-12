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
/// start at `base` within each lane. Each lane is read in order and written
/// at stride `width`; a null slot takes zero bytes.
pub fn splitStreams(comptime width: usize, region: []u8, body: []const u8, total: usize, base: usize, present: usize, validity: ?BitRange) void {
    const Slot = [width]u8;
    const out: []Slot = @as([*]Slot, @ptrCast(region.ptr))[0 .. region.len / width];
    if (validity) |range| {
        // Slot by slot: each slot reads the next value of every lane, or
        // keeps none of them. The index stops at the last present value,
        // so a null slot reads a value it then clears.
        if (present == 0) return bits.fillBytes(region, 0);
        var k: usize = 0;
        for (out, 0..) |*slot, i| {
            const bit: u8 = @intFromBool(range.get(i));
            const keep = @as(u8, 0) -% bit;
            const at = base + @min(k, present - 1);
            inline for (0..width) |lane| slot[lane] = body[lane * total + at] & keep;
            k += bit;
        }
    } else {
        for (0..width) |lane| {
            const stream = body[lane * total + base ..][0..present];
            for (out, stream) |*slot, byte| slot[lane] = byte;
        }
    }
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
    while (i < out.len) {
        const take = @min(64, out.len - i);
        const mask = lowMask(take);
        const word = bits.load64(validity.bits, validity.start + i) & mask;
        if (word == mask) {
            @memcpy(out[i..][0..take], in[k..][0..take]);
            k += take;
        } else if (word == 0) {
            bits.fillBytes(std.mem.sliceAsBytes(out[i..][0..take]), 0);
        } else {
            var w = word;
            for (out[i..][0..take]) |*slot| {
                if (w & 1 == 1) {
                    slot.* = in[k];
                    k += 1;
                } else {
                    slot.* = @splat(0);
                }
                w >>= 1;
            }
        }
        i += take;
    }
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
    const Word = @Int(.unsigned, width * 8);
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
            // Branch-free: every slot reads its entry, and a null slot keeps
            // none of its bytes. A slot that fills a register is masked as a number.
            var k: usize = pos;
            var w = mask;
            for (chunk) |*slot| {
                const present_bit: u8 = @intCast(w & 1);
                if (width == 4 or width == 8) {
                    const entry: Word = @bitCast(entries[buf[k]]);
                    slot.* = @bitCast(entry & (@as(Word, 0) -% present_bit));
                } else {
                    const entry: @Vector(width, u8) = entries[buf[k]];
                    slot.* = entry & @as(@Vector(width, u8), @splat(@as(u8, 0) -% present_bit));
                }
                k += present_bit;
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
/// the previous slot ends.
pub fn expandEnds(ends: []u32, present: usize, previous_end: u32, validity: BitRange) void {
    var dense = present;
    var i = validity.len;
    while (i > 0) {
        i -= 1;
        if (validity.get(i)) {
            dense -= 1;
            ends[i] = ends[dense];
        } else {
            ends[i] = if (dense > 0) ends[dense - 1] else previous_end;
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
