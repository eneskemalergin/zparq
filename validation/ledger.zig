//! An allocator for sweeps that run the same reads thousands of times. It records every
//! live allocation, so it finds each leak and each free of memory that is not live or has
//! another size, and it keeps freed blocks for the next case. A debug allocator maps and
//! unmaps every large block of every case, which takes most of a sweep's time.

const std = @import("std");

const Alignment = std.mem.Alignment;

pub const Ledger = struct {
    /// Blocks not in use, by the power of two that is their size.
    free: [64]?*Block = @splat(null),
    live: std.AutoHashMapUnmanaged(usize, Entry) = .empty,
    /// A free or a resize named memory that is not live, or gave another size or alignment.
    misused: bool = false,
    /// Bytes of the live allocations, and the most of them since the caller cleared it.
    bytes: usize = 0,
    peak: usize = 0,

    const Block = struct { next: ?*Block };
    const Entry = struct { len: usize, alignment: Alignment };
    /// The smallest block. Every block lies at a multiple of its size or of a page.
    const least = 6;
    const pages = std.heap.page_allocator;

    pub fn allocator(ledger: *Ledger) std.mem.Allocator {
        return .{ .ptr = ledger, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = release } };
    }

    /// Ends a case: whether it left no allocation and freed nothing wrongly. What it left
    /// goes back to the ledger, which starts the next case clean.
    pub fn settle(ledger: *Ledger) bool {
        const clean = ledger.live.count() == 0 and !ledger.misused;
        var entries = ledger.live.iterator();
        while (entries.next()) |entry| ledger.keep(entry.key_ptr.*, entry.value_ptr.*);
        ledger.live.clearRetainingCapacity();
        ledger.bytes = 0;
        ledger.misused = false;
        return clean;
    }

    pub fn deinit(ledger: *Ledger) void {
        _ = ledger.settle();
        ledger.live.deinit(pages);
        // The blocks live until the process ends: small ones share pages.
        ledger.* = undefined;
    }

    fn class(entry: Entry) u6 {
        return @intCast(@max(least, std.math.log2_int_ceil(usize, @max(entry.len, entry.alignment.toByteUnits(), 1))));
    }

    fn keep(ledger: *Ledger, address: usize, entry: Entry) void {
        const block: *Block = @ptrFromInt(address);
        const size = class(entry);
        block.* = .{ .next = ledger.free[size] };
        ledger.free[size] = block;
    }

    /// Maps blocks of 2^`size` bytes: one, or as many as 64 KiB hold.
    fn refill(ledger: *Ledger, size: u6) ?*Block {
        const bytes = @as(usize, 1) << size;
        const span = @max(bytes, 64 * 1024);
        const mapped = pages.rawAlloc(span, .fromByteUnits(std.heap.page_size_min), @returnAddress()) orelse return null;
        var at: usize = bytes;
        while (at < span) : (at += bytes) {
            const block: *Block = @ptrCast(@alignCast(mapped + at));
            block.* = .{ .next = ledger.free[size] };
            ledger.free[size] = block;
        }
        return @ptrCast(@alignCast(mapped));
    }

    fn alloc(context: *anyopaque, len: usize, alignment: Alignment, _: usize) ?[*]u8 {
        const ledger: *Ledger = @ptrCast(@alignCast(context));
        std.debug.assert(alignment.toByteUnits() <= std.heap.page_size_min);
        const entry: Entry = .{ .len = len, .alignment = alignment };
        const size = class(entry);
        ledger.live.ensureUnusedCapacity(pages, 1) catch return null;
        const block = if (ledger.free[size]) |held| blk: {
            ledger.free[size] = held.next;
            break :blk held;
        } else ledger.refill(size) orelse return null;
        ledger.live.putAssumeCapacityNoClobber(@intFromPtr(block), entry);
        ledger.count(len, 0);
        return @ptrCast(block);
    }

    fn count(ledger: *Ledger, added: usize, dropped: usize) void {
        ledger.bytes = ledger.bytes + added - dropped;
        ledger.peak = @max(ledger.peak, ledger.bytes);
    }

    /// The live entry of `memory`, or null, noted as misuse, when it is not one.
    fn find(ledger: *Ledger, memory: []u8, alignment: Alignment) ?*Entry {
        if (ledger.live.getPtr(@intFromPtr(memory.ptr))) |entry| {
            if (entry.len == memory.len and entry.alignment == alignment) return entry;
        }
        ledger.misused = true;
        return null;
    }

    fn resize(context: *anyopaque, memory: []u8, alignment: Alignment, len: usize, _: usize) bool {
        const ledger: *Ledger = @ptrCast(@alignCast(context));
        const entry = ledger.find(memory, alignment) orelse return false;
        const resized: Entry = .{ .len = len, .alignment = alignment };
        if (class(resized) != class(entry.*)) return false;
        ledger.count(len, entry.len);
        entry.* = resized;
        return true;
    }

    fn remap(context: *anyopaque, memory: []u8, alignment: Alignment, len: usize, address: usize) ?[*]u8 {
        return if (resize(context, memory, alignment, len, address)) memory.ptr else null;
    }

    fn release(context: *anyopaque, memory: []u8, alignment: Alignment, _: usize) void {
        const ledger: *Ledger = @ptrCast(@alignCast(context));
        const entry = ledger.find(memory, alignment) orelse return;
        ledger.count(0, entry.len);
        ledger.keep(@intFromPtr(memory.ptr), entry.*);
        _ = ledger.live.remove(@intFromPtr(memory.ptr));
    }
};

test "[failure] - [ledger]: a leak and every wrong free are found, and the next case starts clean" {
    var ledger: Ledger = .{};
    defer ledger.deinit();
    const gpa = ledger.allocator();
    const first = try gpa.alloc(u8, 100);
    try std.testing.expect(!ledger.settle());
    try std.testing.expect(ledger.settle());
    // The block of the leaked allocation serves again.
    const again = try gpa.alloc(u8, 90);
    try std.testing.expectEqual(first.ptr, again.ptr);
    gpa.free(again);
    try std.testing.expect(ledger.settle());
    gpa.rawFree(again, .@"1", @returnAddress());
    try std.testing.expect(!ledger.settle());
    const short = try gpa.alloc(u8, 32);
    gpa.rawFree(short[0..31], .@"1", @returnAddress());
    try std.testing.expect(!ledger.settle());
}

test "[property] - [ledger]: live allocations never overlap and keep their alignment and bytes" {
    var ledger: Ledger = .{};
    defer ledger.deinit();
    const gpa = ledger.allocator();
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var held: [40][]align(64) u8 = undefined;
    for (&held, 0..) |*slice, i| {
        slice.* = try gpa.alignedAlloc(u8, .@"64", random.uintLessThan(usize, 100_000));
        @memset(slice.*, @intCast(i));
    }
    for (0..2000) |_| {
        const i = random.uintLessThan(usize, held.len);
        if (random.boolean()) held[i] = try gpa.realloc(held[i], random.uintLessThan(usize, 100_000)) else {
            gpa.free(held[i]);
            held[i] = try gpa.alignedAlloc(u8, .@"64", random.uintLessThan(usize, 100_000));
        }
        @memset(held[i], @intCast(i));
        const other = random.uintLessThan(usize, held.len);
        try std.testing.expect(std.mem.allEqual(u8, held[other], @intCast(other)));
    }
    for (held) |slice| gpa.free(slice);
    try std.testing.expect(ledger.settle());
}
