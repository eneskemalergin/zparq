//! Byte budgets for allocations whose size comes from file input.
//!
//! A `Budget` counts the live bytes charged to one call. An `Allocator` wraps
//! a backing allocator and charges every allocation, resize, and remap to its
//! budget. A request past the limit is refused before the backing allocator
//! runs, and `denied` records that the refusal came from the budget rather
//! than from the backing allocator. Frees return their bytes to the budget; a
//! free of bytes the budget never charged fills it, so that error refuses every
//! later charge instead of raising the limit. The wrapper is for one call: it
//! must not outlive the budget it names.

const std = @import("std");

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

pub const Allocator = struct {
    backing: std.mem.Allocator,
    budget: *Budget,

    const vtable: std.mem.Allocator.VTable = .{ .alloc = alloc, .resize = resize, .remap = remap, .free = free };

    pub fn allocator(owner: *Allocator) std.mem.Allocator {
        return .{ .ptr = owner, .vtable = &vtable };
    }

    /// The allocator that `given` takes its memory from, without the budgets around it.
    pub fn backingOf(given: std.mem.Allocator) std.mem.Allocator {
        var inner = given;
        while (inner.vtable == &vtable) inner = @as(*const Allocator, @ptrCast(@alignCast(inner.ptr))).backing;
        return inner;
    }

    fn alloc(ptr: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const owner: *Allocator = @ptrCast(@alignCast(ptr));
        if (!owner.budget.allows(len)) return null;
        const result = owner.backing.rawAlloc(len, alignment, ra) orelse return null;
        owner.budget.used += len;
        return result;
    }

    fn resize(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) bool {
        const owner: *Allocator = @ptrCast(@alignCast(ptr));
        if (!owner.budget.allows(len -| bytes.len)) return false;
        if (!owner.backing.rawResize(bytes, alignment, len, ra)) return false;
        owner.budget.release(bytes.len);
        owner.budget.used +|= len;
        return true;
    }

    fn remap(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
        const owner: *Allocator = @ptrCast(@alignCast(ptr));
        if (!owner.budget.allows(len -| bytes.len)) return null;
        const result = owner.backing.rawRemap(bytes, alignment, len, ra) orelse return null;
        owner.budget.release(bytes.len);
        owner.budget.used +|= len;
        return result;
    }

    fn free(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const owner: *Allocator = @ptrCast(@alignCast(ptr));
        owner.backing.rawFree(bytes, alignment, ra);
        owner.budget.release(bytes.len);
    }
};

test "[failure] - [budget]: a release of bytes never charged fills the budget instead of raising it" {
    var storage: [64]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&storage);
    var budget: Budget = .{ .used = 0, .limit = 32 };
    var charged: Allocator = .{ .backing = fixed.allocator(), .budget = &budget };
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
    var charged: Allocator = .{ .backing = fixed.allocator(), .budget = &budget };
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
    var charged: Allocator = .{ .backing = std.testing.allocator, .budget = &budget };
    const gpa = charged.allocator();
    try std.testing.expectError(error.OutOfMemory, gpa.alloc(u8, 33));
    const bytes = try gpa.alloc(u8, 32);
    defer gpa.free(bytes);
    try std.testing.expectError(error.OutOfMemory, gpa.alloc(u8, 1));
}
