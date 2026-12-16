//! Memory whose size a file asks for: budgets that bound it, and huge pages that make large buffers cheap to fill.
//!
//! A `Budget` counts the live bytes charged to one call. A `BudgetAllocator` wraps
//! a backing allocator and charges every allocation, resize, and remap to its
//! budget. A request past the limit is refused before the backing allocator
//! runs, and `denied` records that the refusal came from the budget rather
//! than from the backing allocator. Frees return their bytes to the budget; a
//! free of bytes the budget never charged fills it, so that error refuses every
//! later charge instead of raising the limit. The wrapper is for one call: it
//! must not outlive the budget it names.

const std = @import("std");
const builtin = @import("builtin");

// --- Budgets ---

pub const Budget = struct {
    used: usize,
    limit: usize,
    denied: bool = false,

    fn allows(budget: *Budget, extra: usize) bool {
        budget.denied = extra > budget.limit -| budget.used;
        return !budget.denied;
    }

    /// Returns `n` charged bytes. More than the budget holds means a block it
    /// never charged was freed through it, and the budget counts as full.
    fn release(budget: *Budget, n: usize) void {
        budget.used = std.math.sub(usize, budget.used, n) catch budget.limit;
    }
};

pub const BudgetAllocator = struct {
    backing: std.mem.Allocator,
    budget: *Budget,

    const vtable: std.mem.Allocator.VTable = .{ .alloc = alloc, .resize = resize, .remap = remap, .free = free };

    pub fn allocator(owner: *BudgetAllocator) std.mem.Allocator {
        return .{ .ptr = owner, .vtable = &vtable };
    }

    /// The allocator that `given` takes its memory from, without the budgets around it.
    pub fn backingOf(given: std.mem.Allocator) std.mem.Allocator {
        var inner = given;
        while (inner.vtable == &vtable) inner = @as(*const BudgetAllocator, @ptrCast(@alignCast(inner.ptr))).backing;
        return inner;
    }

    fn alloc(ptr: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const owner: *BudgetAllocator = @ptrCast(@alignCast(ptr));
        if (!owner.budget.allows(len)) return null;
        const result = owner.backing.rawAlloc(len, alignment, ra) orelse return null;
        owner.budget.used += len;
        return result;
    }

    fn resize(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) bool {
        const owner: *BudgetAllocator = @ptrCast(@alignCast(ptr));
        if (!owner.budget.allows(len -| bytes.len)) return false;
        if (!owner.backing.rawResize(bytes, alignment, len, ra)) return false;
        owner.budget.release(bytes.len);
        owner.budget.used +|= len;
        return true;
    }

    fn remap(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
        const owner: *BudgetAllocator = @ptrCast(@alignCast(ptr));
        if (!owner.budget.allows(len -| bytes.len)) return null;
        const result = owner.backing.rawRemap(bytes, alignment, len, ra) orelse return null;
        owner.budget.release(bytes.len);
        owner.budget.used +|= len;
        return result;
    }

    fn free(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const owner: *BudgetAllocator = @ptrCast(@alignCast(ptr));
        owner.backing.rawFree(bytes, alignment, ra);
        owner.budget.release(bytes.len);
    }
};

// --- Huge pages ---

const huge_page = 2 * 1024 * 1024;

/// Whether `buffer` is so large that `adviseHugePages` may have found a huge page in it.
pub fn mayHoldHugePages(buffer: []const u8) bool {
    return buffer.len >= huge_page;
}

/// Whether `allocator` is that of libc, whose `realloc` copies a buffer when the kernel will
/// not move it. Advice about a part of a mapping splits the mapping, and other allocators
/// take it for granted that the kernel resizes theirs whole.
fn takesAdvice(allocator: std.mem.Allocator) bool {
    if (builtin.os.tag != .linux or !builtin.link_libc) return false;
    return BudgetAllocator.backingOf(allocator).vtable == std.heap.c_allocator.vtable;
}

/// Asks the kernel to back the whole huge pages inside `buffer`, which `allocator` gave, with
/// huge pages, so that filling new memory takes one page fault per 2 MiB instead of 512. A
/// kernel that ignores or refuses the advice leaves the buffer as it was.
pub fn adviseHugePages(allocator: std.mem.Allocator, buffer: []u8) void {
    if (!takesAdvice(allocator)) return;
    const start = std.mem.alignForward(usize, @intFromPtr(buffer.ptr), huge_page);
    const end = std.mem.alignBackward(usize, @intFromPtr(buffer.ptr) + buffer.len, huge_page);
    if (end <= start) return;
    _ = std.os.linux.madvise(@ptrFromInt(start), end - start, std.os.linux.MADV.HUGEPAGE);
}

// --- Tests ---

test "[failure] - [budget]: a release of bytes never charged fills the budget instead of raising it" {
    var storage: [64]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&storage);
    var budget: Budget = .{ .used = 0, .limit = 32 };
    var charged: BudgetAllocator = .{ .backing = fixed.allocator(), .budget = &budget };
    const gpa = charged.allocator();
    // A block taken from the backing allocator and freed through the budget was
    // never charged, so the budget cannot know what it holds any more.
    const stray = try fixed.allocator().alloc(u8, 8);
    gpa.free(stray);
    try std.testing.expectError(error.OutOfMemory, gpa.alloc(u8, 1));
    try std.testing.expect(budget.denied);
}

test "[failure] - [budget]: an in-place resize counts its growth against the limit" {
    var storage: [64]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&storage);
    var budget: Budget = .{ .used = 0, .limit = 32 };
    var charged: BudgetAllocator = .{ .backing = fixed.allocator(), .budget = &budget };
    const gpa = charged.allocator();

    const bytes = try gpa.alloc(u8, 16);
    try std.testing.expectEqual(@as(usize, 16), budget.used);
    // The block is the last one in the buffer, so it grows in place.
    try std.testing.expect(gpa.resize(bytes, 24));
    try std.testing.expectEqual(@as(usize, 24), budget.used);
    // Growth past the limit is refused, and the block keeps its length.
    const grown: []u8 = bytes.ptr[0..24];
    try std.testing.expect(!gpa.resize(grown, 40));
    try std.testing.expectEqual(@as(usize, 24), budget.used);
    gpa.free(grown);
    try std.testing.expectEqual(@as(usize, 0), budget.used);
}

test "[edge] - [budget]: an allocation may fill the budget to its last byte" {
    var budget: Budget = .{ .used = 0, .limit = 32 };
    var charged: BudgetAllocator = .{ .backing = std.testing.allocator, .budget = &budget };
    const gpa = charged.allocator();
    try std.testing.expectError(error.OutOfMemory, gpa.alloc(u8, 33));
    const bytes = try gpa.alloc(u8, 32);
    defer gpa.free(bytes);
    try std.testing.expectError(error.OutOfMemory, gpa.alloc(u8, 1));
}

test "[regression] - [memory]: a buffer that was advised can grow, whichever allocator gave it" {
    const size = 2 * 1024 * 1024;
    var state: Budget = .{ .used = 0, .limit = 64 * size };
    var charged: BudgetAllocator = .{ .backing = std.heap.page_allocator, .budget = &state };
    for ([_]std.mem.Allocator{ std.heap.page_allocator, charged.allocator(), std.testing.allocator, std.heap.c_allocator }) |allocator| {
        var list: std.ArrayList(u8) = .empty;
        defer list.deinit(allocator);
        // Sizes that hold a huge page inside, whatever the buffer's address.
        for ([_]usize{ 2 * size + 1, 3 * size, 5 * size }) |capacity| {
            try list.ensureTotalCapacityPrecise(allocator, capacity);
            adviseHugePages(allocator, list.allocatedSlice());
            try list.append(allocator, 7);
        }
        try std.testing.expectEqualSlices(u8, &.{ 7, 7, 7 }, list.items);
    }
}
