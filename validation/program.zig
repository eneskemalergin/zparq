//! The validation program: the adapters that drive the zparq module and the
//! whole-file validator, compiled once. The program runs as one of its commands
//! by its own name, so each name is a copy of this program:
//!
//!   zparq-dump, zparq-rewrite, zparq-record-write, zparq-ingest, zparq-stream,
//!   zparq-ipc-write, zparq-ipc-rewrite, zparq-prune, zparq-table  the adapters
//!   validate                                                     leaks, corrupt, sources, single-stream
//!
//! Also `zparq-validate COMMAND OPERANDS...` runs any of them. A command reads
//! its operands as its own program did: `zparq-dump FILE file spaced` and
//! `zparq-validate dump FILE file spaced` are the same run.

const builtin = @import("builtin");
const std = @import("std");
const dump = @import("adapters/dump.zig");
const ingest = @import("adapters/ingest.zig");
const ipc = @import("adapters/ipc.zig");
const prune = @import("adapters/prune.zig");
const record_write = @import("adapters/record_write.zig");
const rewrite = @import("adapters/rewrite.zig");
const stream = @import("adapters/stream.zig");
const table = @import("adapters/table.zig");
const validate = @import("validate.zig");

// In a safety build, Zig fills every new and every freed allocation. The memset that Zig
// 0.16 links for that stores one byte at a time, which takes most of a sweep's time, so
// this program brings its own. The timed ReleaseFast build keeps what a user's program has.
comptime {
    if (std.debug.runtime_safety and builtin.cpu.arch == .x86_64 and builtin.zig_version.minor < 17) {
        @export(&fill, .{ .name = "memset", .linkage = .strong });
    }
}

fn fill(target: [*]u8, value: c_int, count: usize) callconv(.c) [*]u8 {
    asm volatile ("rep stosb"
        :
        : [target] "{rdi}" (target),
          [count] "{rcx}" (count),
          [value] "{al}" (@as(u8, @truncate(@as(c_uint, @bitCast(value))))),
        : .{ .rdi = true, .rcx = true, .memory = true });
    return target;
}

pub fn main(init: std.process.Init) !u8 {
    const arena = init.arena.allocator();
    const argv = try init.minimal.args.toSlice(arena);
    // args[0] is the command and args[1..] its operands. A copy named for an
    // adapter has the command in its name; otherwise the command is argv[1].
    const args: []const []const u8 = if (adapterName(std.fs.path.basename(argv[0]))) |name| blk: {
        const list = try arena.alloc([]const u8, argv.len);
        list[0] = name;
        for (argv[1..], list[1..]) |arg, *slot| slot.* = arg;
        break :blk list;
    } else blk: {
        const list = try arena.alloc([]const u8, argv.len - 1);
        for (argv[1..], list) |arg, *slot| slot.* = arg;
        break :blk list;
    };
    if (args.len == 0) return validate.usage();
    const command = args[0];
    if (std.mem.eql(u8, command, "dump")) {
        try dump.run(init, args);
        return 0;
    }
    if (std.mem.eql(u8, command, "rewrite")) {
        try rewrite.run(init, args);
        return 0;
    }
    if (std.mem.eql(u8, command, "record-write")) {
        try record_write.run(init, args);
        return 0;
    }
    if (std.mem.eql(u8, command, "ingest")) {
        try ingest.run(init, args);
        return 0;
    }
    if (std.mem.eql(u8, command, "stream")) {
        try stream.run(init, args);
        return 0;
    }
    if (std.mem.eql(u8, command, "ipc-write") or std.mem.eql(u8, command, "ipc-rewrite")) {
        try ipc.run(init, args);
        return 0;
    }
    if (std.mem.eql(u8, command, "prune")) {
        try prune.run(init, args);
        return 0;
    }
    if (std.mem.eql(u8, command, "table")) {
        try table.run(init, args);
        return 0;
    }
    return validate.run(init, args);
}

/// The adapter that a program of this name runs as, or null for any other name.
fn adapterName(program: []const u8) ?[]const u8 {
    inline for (.{ "dump", "rewrite", "record-write", "ingest", "stream", "ipc-write", "ipc-rewrite", "prune", "table" }) |name| {
        if (std.mem.eql(u8, program, "zparq-" ++ name)) return name;
    }
    return null;
}
