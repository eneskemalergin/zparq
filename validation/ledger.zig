//! Allocators for the checks. The library has no limit of its own, so `Ceiling` keeps a file that
//! states 2 GiB from taking the memory of the other checks.
//!
//! `Places` notes where in the code a run allocates, so that a sweep can fail each such place once
//! and not thousands of allocations. A place is a call stack, and a second one when it allocates
//! more than once, as a list does that grows.
//!
//! `Ledger` records every live allocation, so it finds each leak, and each free or resize of memory
//! that is not live or has another size. `settle` ends a case, says whether it was clean, and takes
//! back what it left, which serves the next cases. A block has a power of two as its size, and lies
//! at a multiple of it or of a page. `peak` is the most bytes live since the caller cleared it.

const std = @import("std");

const Alignment = std.mem.Alignment;

pub const most_bytes = 1 << 30;

pub const Ceiling = struct {
    child: std.mem.Allocator,
    bytes: usize = 0,

    pub fn allocator(ceiling: *Ceiling) std.mem.Allocator {
        return .{ .ptr = ceiling, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = release } };
    }

    fn fits(ceiling: *const Ceiling, len: usize, old: usize) bool {
        return len <= most_bytes - @min(most_bytes, ceiling.bytes - old);
    }

    fn alloc(context: *anyopaque, len: usize, alignment: Alignment, address: usize) ?[*]u8 {
        const ceiling: *Ceiling = @ptrCast(@alignCast(context));
        if (!ceiling.fits(len, 0)) return null;
        const memory = ceiling.child.rawAlloc(len, alignment, address) orelse return null;
        ceiling.bytes += len;
        return memory;
    }

    fn resize(context: *anyopaque, memory: []u8, alignment: Alignment, len: usize, address: usize) bool {
        const ceiling: *Ceiling = @ptrCast(@alignCast(context));
        if (!ceiling.fits(len, memory.len) or !ceiling.child.rawResize(memory, alignment, len, address)) return false;
        ceiling.bytes = ceiling.bytes - memory.len + len;
        return true;
    }

    fn remap(context: *anyopaque, memory: []u8, alignment: Alignment, len: usize, address: usize) ?[*]u8 {
        const ceiling: *Ceiling = @ptrCast(@alignCast(context));
        if (!ceiling.fits(len, memory.len)) return null;
        const moved = ceiling.child.rawRemap(memory, alignment, len, address) orelse return null;
        ceiling.bytes = ceiling.bytes - memory.len + len;
        return moved;
    }

    fn release(context: *anyopaque, memory: []u8, alignment: Alignment, address: usize) void {
        const ceiling: *Ceiling = @ptrCast(@alignCast(context));
        ceiling.child.rawFree(memory, alignment, address);
        ceiling.bytes -= memory.len;
    }
};

pub const Places = struct {
    child: std.mem.Allocator,
    known: *Known,
    found: std.AutoArrayHashMapUnmanaged(u64, Occasions) = .empty,
    count: usize = 0,

    pub const Known = std.AutoHashMapUnmanaged(struct { stack: u64, again: bool }, void);
    pub const Occasions = struct { first: usize, last: usize };
    const pages = std.heap.page_allocator;
    const frames = 12;

    pub fn allocator(places: *Places) std.mem.Allocator {
        return .{ .ptr = places, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = release } };
    }

    pub fn deinit(places: *Places) void {
        places.found.deinit(pages);
    }

    pub fn takeNew(places: *Places, number: usize) ?Occasions {
        const occasions = places.found.values()[number];
        const place = places.known.getOrPut(pages, .{ .stack = places.found.keys()[number], .again = occasions.last > occasions.first }) catch return occasions;
        return if (place.found_existing) null else occasions;
    }

    fn alloc(context: *anyopaque, len: usize, alignment: Alignment, address: usize) ?[*]u8 {
        const places: *Places = @ptrCast(@alignCast(context));
        var addresses: [frames]usize = undefined;
        const trace = std.debug.captureCurrentStackTrace(.{ .first_address = address }, &addresses);
        const stack = std.hash.Wyhash.hash(0, std.mem.sliceAsBytes(trace.return_addresses));
        const place = places.found.getOrPutValue(pages, stack, .{ .first = places.count, .last = 0 }) catch return null;
        place.value_ptr.last = places.count;
        places.count += 1;
        return places.child.rawAlloc(len, alignment, address);
    }

    fn resize(context: *anyopaque, memory: []u8, alignment: Alignment, len: usize, address: usize) bool {
        const places: *Places = @ptrCast(@alignCast(context));
        return places.child.rawResize(memory, alignment, len, address);
    }

    fn remap(context: *anyopaque, memory: []u8, alignment: Alignment, len: usize, address: usize) ?[*]u8 {
        const places: *Places = @ptrCast(@alignCast(context));
        return places.child.rawRemap(memory, alignment, len, address);
    }

    fn release(context: *anyopaque, memory: []u8, alignment: Alignment, address: usize) void {
        const places: *Places = @ptrCast(@alignCast(context));
        places.child.rawFree(memory, alignment, address);
    }
};

pub const Ledger = struct {
    free: [64]?*Block = @splat(null),
    live: std.AutoHashMapUnmanaged(usize, Entry) = .empty,
    misused: bool = false,
    bytes: usize = 0,
    peak: usize = 0,

    const Block = struct { next: ?*Block };
    const Entry = struct { len: usize, alignment: Alignment };
    const least_class = 6;
    const pages = std.heap.page_allocator;

    pub fn allocator(ledger: *Ledger) std.mem.Allocator {
        return .{ .ptr = ledger, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = release } };
    }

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
        ledger.* = undefined;
    }

    fn class(entry: Entry) u6 {
        return @intCast(@max(least_class, std.math.log2_int_ceil(usize, @max(entry.len, entry.alignment.toByteUnits(), 1))));
    }

    fn keep(ledger: *Ledger, address: usize, entry: Entry) void {
        const block: *Block = @ptrFromInt(address);
        const size = class(entry);
        block.* = .{ .next = ledger.free[size] };
        ledger.free[size] = block;
    }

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
        if (len > most_bytes - ledger.bytes) return null;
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

test "[unit] - [places]: a call stack is new once alone, and once when it allocates again" {
    var known: Places.Known = .empty;
    defer known.deinit(Places.pages);
    const loop_then_one = [_][2]?Places.Occasions{
        .{ .{ .first = 0, .last = 0 }, .{ .first = 1, .last = 1 } },
        .{ .{ .first = 0, .last = 2 }, null },
        .{ null, null },
    };
    for (loop_then_one, [_]usize{ 1, 3, 4 }) |expected, rounds| {
        var places: Places = .{ .child = std.testing.allocator, .known = &known };
        defer places.deinit();
        const gpa = places.allocator();
        for (0..rounds) |_| gpa.free(try gpa.alloc(u8, 10));
        gpa.free(try gpa.alloc(u8, 10));
        try std.testing.expectEqual(rounds + 1, places.count);
        for (expected, 0..) |occasions, number| try std.testing.expectEqual(occasions, places.takeNew(number));
    }
}

test "[failure] - [ledger]: a leak and every wrong free are found, and the next case starts clean" {
    var ledger: Ledger = .{};
    defer ledger.deinit();
    const gpa = ledger.allocator();
    const first = try gpa.alloc(u8, 100);
    try std.testing.expect(!ledger.settle());
    try std.testing.expect(ledger.settle());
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
