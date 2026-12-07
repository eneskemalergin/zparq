//! Storage of assembled record arrays: the block that holds one array's
//! descriptors and adopted batches, its shared owner, and the pool a stream
//! recycles blocks and batches through.

const std = @import("std");

const arrow = @import("arrow.zig");
const batch_mod = @import("batch.zig");
const decode = @import("decode.zig");

/// Recycled storage of a stream: one block for descriptors and up to
/// `batch_limit` batches of adopted windows. Storage returned by released
/// arrays goes back here, so a steady stream allocates nothing per batch. The
/// pool lives while its stream and every array taken from it are alive, so an
/// array may outlive the stream. Once the stream closes the pool, returned
/// storage is freed instead of kept. Its state is single-threaded.
pub const Pool = struct {
    allocator: std.mem.Allocator,
    spare: ?[]align(64) u8 = null,
    batches: std.ArrayList(batch_mod.ColumnChunk) = .empty,
    /// Capacity of `batches`, kept as batches enter and leave so that the
    /// limits are checked without walking the pool.
    batch_bytes: u128 = 0,
    /// Most batches kept; one per adopted leaf is enough for a steady stream.
    batch_limit: usize,
    /// Most bytes of capacity the pool keeps: the stream sets it to the decode
    /// budget left after its windows, so the pool stays inside that budget.
    byte_limit: u128 = 0,
    open: bool = true,
    /// The stream, plus one for each assembled array whose block is outstanding.
    references: usize = 1,

    pub fn create(allocator: std.mem.Allocator, batch_limit: usize) error{OutOfMemory}!*Pool {
        const pool = try allocator.create(Pool);
        errdefer allocator.destroy(pool);
        pool.* = .{ .allocator = allocator, .batch_limit = batch_limit };
        try pool.batches.ensureTotalCapacity(allocator, batch_limit);
        return pool;
    }

    /// Stops recycling and frees what the pool holds now.
    pub fn close(pool: *Pool) void {
        pool.open = false;
        pool.freeStorage();
    }

    /// Drops one reference: the stream's, or an array's after its storage was given back.
    /// The pool is freed with its last reference.
    pub fn release(pool: *Pool) void {
        pool.references -= 1;
        if (pool.references == 0) {
            pool.freeStorage();
            pool.allocator.destroy(pool);
        }
    }

    pub fn freeStorage(pool: *Pool) void {
        if (pool.spare) |spare| pool.allocator.free(spare);
        pool.spare = null;
        for (pool.batches.items) |*batch| batch.deinit(pool.allocator);
        pool.batches.deinit(pool.allocator);
        pool.batches = .empty;
        pool.batch_bytes = 0;
    }

    /// Frees storage until the pool holds at most `limit` bytes of capacity.
    pub fn trimTo(pool: *Pool, limit: u128) void {
        while (pool.retainedBytes() > limit and pool.batches.items.len > 0) {
            var batch = pool.takeBatch().?;
            batch.deinit(pool.allocator);
        }
        if (pool.retainedBytes() > limit) {
            if (pool.spare) |spare| pool.allocator.free(spare);
            pool.spare = null;
        }
    }

    /// Bytes of capacity the pool holds, which the stream's decode budget counts.
    pub fn retainedBytes(pool: *const Pool) u128 {
        return (if (pool.spare) |spare| spare.len else 0) + pool.batch_bytes;
    }

    /// A batch from the pool, cleared and keeping its capacity, or null.
    pub fn takeBatch(pool: *Pool) ?batch_mod.ColumnChunk {
        var batch = pool.batches.pop() orelse return null;
        pool.batch_bytes -= decode.batchBytes(&batch);
        return batch;
    }

    /// Takes back a batch: keeps it for reuse when the pool has room and it
    /// holds capacity, and frees it otherwise. Leaves `batch` empty.
    pub fn giveBatch(pool: *Pool, batch: *batch_mod.ColumnChunk) void {
        defer batch.* = .{};
        // The pool counts the buffers of `decode.batchBytes`, so a dictionary's
        // offsets are not kept.
        batch.dict_offsets.clearAndFree(pool.allocator);
        const bytes = decode.batchBytes(batch);
        if (pool.open and pool.batches.items.len < pool.batch_limit and bytes > 0 and pool.retainedBytes() + bytes <= pool.byte_limit) {
            batch.clear();
            pool.batches.appendAssumeCapacity(batch.*);
            pool.batch_bytes += bytes;
            return;
        }
        batch.deinit(pool.allocator);
    }

    pub fn take(pool: *Pool, size: usize) error{OutOfMemory}![]align(64) u8 {
        if (pool.spare) |spare| {
            if (spare.len >= size) {
                pool.spare = null;
                return spare;
            }
            pool.allocator.free(spare);
            pool.spare = null;
        }
        // Batches differ by a few rows. The eighth over keeps the block from being replaced
        // for each that is a little larger, and memory that is never written costs nothing.
        return pool.allocator.alignedAlloc(u8, .@"64", size + size / 8);
    }

    /// Keeps `block` as the spare when the pool is open and the block, with the
    /// batches held, fits `byte_limit`; frees it otherwise.
    pub fn give(pool: *Pool, block: []align(64) u8) void {
        if (!pool.open or pool.batch_bytes + block.len > pool.byte_limit) return pool.allocator.free(block);
        if (pool.spare) |spare| {
            if (spare.len >= block.len) return pool.allocator.free(block);
            pool.allocator.free(spare);
        }
        pool.spare = block;
    }
};

/// Shared owner of the descriptors of one assembled array. It lives inside
/// the block it owns, so the last release gives the block back and nothing else.
pub const BlockOwner = struct {
    allocator: std.mem.Allocator,
    block: []align(64) u8,
    references: usize,
    pool: ?*Pool,
    /// The adopted batches, released with the array. Lives in `block`.
    kept: []batch_mod.ColumnChunk = &.{},

    pub fn release(owner: *BlockOwner) void {
        owner.references -= 1;
        if (owner.references != 0) return;
        const block = owner.block;
        const kept = owner.kept;
        if (owner.pool) |pool| {
            for (kept) |*batch| pool.giveBatch(batch);
            pool.give(block);
            pool.release();
        } else {
            for (kept) |*batch| batch.deinit(owner.allocator);
            owner.allocator.free(block);
        }
    }
};

pub fn releaseArray(array: *arrow.Array) callconv(.c) void {
    const owner: *BlockOwner = @ptrCast(@alignCast(array.private_data.?));
    arrow.releaseChildren(array);
    array.release = null;
    array.private_data = null;
    owner.release();
}

test "[edge] - [record pool]: a released block stays only while the pool is open and has room for it" {
    const gpa = std.testing.allocator;
    const pool = try Pool.create(gpa, 1);
    pool.byte_limit = 128;
    pool.give(try gpa.alignedAlloc(u8, .@"64", 192));
    try std.testing.expectEqual(@as(u128, 0), pool.retainedBytes());
    pool.give(try gpa.alignedAlloc(u8, .@"64", 128));
    try std.testing.expectEqual(@as(u128, 128), pool.retainedBytes());
    const block = try pool.take(100);
    try std.testing.expectEqual(@as(usize, 128), block.len);
    pool.close();
    pool.give(block);
    try std.testing.expectEqual(@as(u128, 0), pool.retainedBytes());
    pool.release();
}
