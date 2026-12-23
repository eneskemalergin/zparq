//! Huge pages, which make a large buffer cheap to fill. Internal.
//!
//! A new buffer costs a page fault for every 4 KiB that is written to it, and one for every 2 MiB
//! where the kernel gives huge pages. They are asked for only in memory of libc's allocator, since
//! other allocators resize whole mappings, which the advice would split. The kernel may ignore it.

const std = @import("std");
const builtin = @import("builtin");

const huge_page = 2 * 1024 * 1024;

pub fn mayHoldHugePages(buffer: []const u8) bool {
    return buffer.len >= huge_page;
}

fn takesAdvice(allocator: std.mem.Allocator) bool {
    if (builtin.os.tag != .linux or !builtin.link_libc) return false;
    return allocator.vtable == std.heap.c_allocator.vtable;
}

pub fn adviseHugePages(allocator: std.mem.Allocator, buffer: []u8) void {
    if (!takesAdvice(allocator)) return;
    const start = std.mem.alignForward(usize, @intFromPtr(buffer.ptr), huge_page);
    const end = std.mem.alignBackward(usize, @intFromPtr(buffer.ptr) + buffer.len, huge_page);
    if (end <= start) return;
    _ = std.os.linux.madvise(@ptrFromInt(start), end - start, std.os.linux.MADV.HUGEPAGE);
}

// --- Tests ---

test "[regression] - [memory]: a buffer that was advised can grow, whichever allocator gave it" {
    const size = 2 * 1024 * 1024;
    for ([_]std.mem.Allocator{ std.heap.page_allocator, std.testing.allocator, std.heap.c_allocator }) |allocator| {
        var list: std.ArrayList(u8) = .empty;
        defer list.deinit(allocator);
        for ([_]usize{ 2 * size + 1, 3 * size, 5 * size }) |capacity| {
            try list.ensureTotalCapacityPrecise(allocator, capacity);
            adviseHugePages(allocator, list.allocatedSlice());
            try list.append(allocator, 7);
        }
        try std.testing.expectEqualSlices(u8, &.{ 7, 7, 7 }, list.items);
    }
}
