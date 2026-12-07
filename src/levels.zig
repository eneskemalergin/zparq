//! Repetition and definition levels as bit masks, 64 entries at a time: which of them
//! reach a level, how many do, and a mask's bits packed by another mask.

const std = @import("std");

/// Entries of one block, and bits of its mask.
pub const block = 64;

const Lanes = @Vector(block, u16);

/// Bit `i` is set where `levels[i] >= bound`. `levels` holds at most `block` entries.
pub fn atLeast(levels: []const u16, bound: u16) u64 {
    if (levels.len >= block) return @bitCast(@as(Lanes, levels[0..block].*) >= @as(Lanes, @splat(bound)));
    var mask: u64 = 0;
    for (levels, 0..) |level, i| mask |= @as(u64, @intFromBool(level >= bound)) << @intCast(i);
    return mask;
}

/// Bit `i` is set where `levels[i] <= bound`. `levels` holds at most `block` entries.
pub fn atMost(levels: []const u16, bound: u16) u64 {
    if (levels.len >= block) return @bitCast(@as(Lanes, levels[0..block].*) <= @as(Lanes, @splat(bound)));
    var mask: u64 = 0;
    for (levels, 0..) |level, i| mask |= @as(u64, @intFromBool(level <= bound)) << @intCast(i);
    return mask;
}

/// Number of entries of `levels` at or above `bound`.
pub fn countAtLeast(levels: []const u16, bound: u16) usize {
    var count: usize = 0;
    var at: usize = 0;
    while (at < levels.len) : (at += block) count += @popCount(atLeast(levels[at..@min(at + block, levels.len)], bound));
    return count;
}

/// Number of entries of `levels` that are zero: the records that start among them.
pub fn countZero(levels: []const u16) usize {
    return levels.len - countAtLeast(levels, 1);
}

/// The index of the entry of `levels` that is the `nth` zero, counted from 1, or
/// `levels.len` when fewer are zero.
pub fn indexOfZero(levels: []const u16, nth: usize) usize {
    std.debug.assert(nth > 0);
    var left = nth;
    var at: usize = 0;
    while (at < levels.len) : (at += block) {
        var zeros = atMost(levels[at..@min(at + block, levels.len)], 0);
        const found = @popCount(zeros);
        if (found < left) {
            left -= found;
            continue;
        }
        while (left > 1) : (left -= 1) zeros &= zeros - 1;
        return at + @ctz(zeros);
    }
    return levels.len;
}

/// Copies `levels`, none of which passes 255, to as many bytes.
pub fn narrow(bytes: []u8, levels: []const u16) void {
    std.debug.assert(bytes.len == levels.len);
    var at: usize = 0;
    while (at + block <= levels.len) : (at += block) bytes[at..][0..block].* = @as(@Vector(block, u8), @truncate(@as(Lanes, levels[at..][0..block].*)));
    for (bytes[at..], levels[at..]) |*byte, level| byte.* = @truncate(level);
}

/// The bits of `values` that `kept` marks, moved together at the low end.
pub fn pack(values: u64, kept: u64) u64 {
    if (kept == std.math.maxInt(u64)) return values;
    var result: u64 = 0;
    var size: u32 = 0;
    var left = kept;
    while (left != 0) {
        // One run of kept bits at a time. The run is shorter than the word here.
        const from = @ctz(left);
        const run = @ctz(~(left >> @intCast(from)));
        const ones = (@as(u64, 1) << @intCast(run)) - 1;
        result |= ((values >> @intCast(from)) & ones) << @intCast(size);
        size += run;
        left &= ~(ones << @intCast(from));
    }
    return result;
}

test "[property] - [levels]: masks, counts, and packed bits match an entry-by-entry reference" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var buffer: [200]u16 = undefined;
    for (0..400) |round| {
        const levels = buffer[0..random.uintAtMost(usize, buffer.len)];
        // Mostly zeros, mostly nonzero, or even.
        for (levels) |*level| level.* = if (random.uintLessThan(usize, 10) < round % 10) 0 else random.uintLessThan(u16, 5);
        const bound = random.uintLessThan(u16, 6);
        var reached: usize = 0;
        var zeros: usize = 0;
        for (levels, 0..) |level, i| {
            reached += @intFromBool(level >= bound);
            if (level != 0) continue;
            zeros += 1;
            try std.testing.expectEqual(i, indexOfZero(levels, zeros));
        }
        try std.testing.expectEqual(levels.len, indexOfZero(levels, zeros + 1));
        try std.testing.expectEqual(reached, countAtLeast(levels, bound));
        try std.testing.expectEqual(zeros, countZero(levels));
        var bytes: [buffer.len]u8 = undefined;
        narrow(bytes[0..levels.len], levels);
        for (bytes[0..levels.len], levels) |byte, level| try std.testing.expectEqual(level, byte);
        const first = levels[0..@min(block, levels.len)];
        for (first, 0..) |level, i| {
            try std.testing.expectEqual(level >= bound, atLeast(first, bound) >> @intCast(i) & 1 == 1);
            try std.testing.expectEqual(level <= bound, atMost(first, bound) >> @intCast(i) & 1 == 1);
        }
        const values = random.int(u64);
        const kept = switch (round % 4) {
            0 => std.math.maxInt(u64),
            1 => random.int(u64),
            2 => random.int(u64) | random.int(u64) | random.int(u64),
            else => atLeast(first, bound),
        };
        var expected: u64 = 0;
        var size: u32 = 0;
        for (0..64) |i| {
            if (kept >> @intCast(i) & 1 == 0) continue;
            expected |= (values >> @intCast(i) & 1) << @intCast(size);
            size += 1;
        }
        try std.testing.expectEqual(expected, pack(values, kept));
    }
}
