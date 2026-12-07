//! Large buffers in huge pages, where the allocator and the kernel allow it.

const std = @import("std");
const builtin = @import("builtin");

const budget = @import("budget.zig");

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
    return budget.Allocator.backingOf(allocator).vtable == std.heap.c_allocator.vtable;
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

test "[regression] - [memory]: a buffer that was advised can grow, whichever allocator gave it" {
    const size = 2 * 1024 * 1024;
    var state: budget.Budget = .{ .used = 0, .limit = 64 * size };
    var charged: budget.Allocator = .{ .backing = std.heap.page_allocator, .budget = &state };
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
