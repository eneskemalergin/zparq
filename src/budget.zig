//! Byte budgets for allocations whose size comes from file input.
//!
//! A `Budget` counts the live bytes charged to one call. An `Allocator` wraps
//! a backing allocator and charges every allocation, resize, and remap to its
//! budget. A request past the limit is refused before the backing allocator
//! runs, and `denied` records that the refusal came from the budget rather
//! than from the backing allocator. Frees return their bytes to the budget.
//! The wrapper is for one call: it must not outlive the budget it names.

const std = @import("std");

pub const Budget = struct {
    used: usize,
    limit: usize,
    denied: bool = false,

    fn allows(budget: *Budget, extra: usize) bool {
        budget.denied = extra > budget.limit - budget.used;
        return !budget.denied;
    }
};

pub const Allocator = struct {
    backing: std.mem.Allocator,
    budget: *Budget,

    pub fn allocator(owner: *Allocator) std.mem.Allocator {
        return .{ .ptr = owner, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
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
        owner.budget.used = owner.budget.used - bytes.len + len;
        return true;
    }

    fn remap(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
        const owner: *Allocator = @ptrCast(@alignCast(ptr));
        if (!owner.budget.allows(len -| bytes.len)) return null;
        const result = owner.backing.rawRemap(bytes, alignment, len, ra) orelse return null;
        owner.budget.used = owner.budget.used - bytes.len + len;
        return result;
    }

    fn free(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const owner: *Allocator = @ptrCast(@alignCast(ptr));
        owner.backing.rawFree(bytes, alignment, ra);
        owner.budget.used -= bytes.len;
    }
};
