//! One program for every command of validation. It is compiled once and installed under several
//! names: as `zparq-NAME` it runs the command NAME, and under any other name, such as `validate`,
//! the command that its first word names.
//!
//! The exit status is 0 when a command found nothing wrong, 1 when it did or could not go on, 2 for
//! words that it does not know, and 3 when there was nothing to check.
//!
//! A safety build fills every new and every freed allocation. The `memset` that Zig 0.16 links for
//! this stores one byte at a time, which would take most of a sweep, so such a build has its own.

const builtin = @import("builtin");
const std = @import("std");

const support = @import("support.zig");

const commands = @import("adapters/dump.zig").commands ++ @import("adapters/ipc.zig").commands ++ @import("adapters/prune.zig").commands ++
    @import("adapters/records.zig").commands ++ @import("adapters/rewrite.zig").commands ++ @import("adapters/stream.zig").commands ++
    @import("validate.zig").commands ++ @import("fuzz.zig").commands ++ @import("random.zig").commands;

comptime {
    if (std.debug.runtime_safety and builtin.cpu.arch == .x86_64 and builtin.zig_version.minor < 17) @export(&fill, .{ .name = "memset", .linkage = .strong });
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
    var args: support.Arguments = try .init(arena, argv[1..]);
    const program = std.fs.path.basename(argv[0]);
    const command = named(std.mem.cutPrefix(u8, program, "zparq-") orelse "") orelse named(args.next() orelse "") orelse {
        for (commands) |command| std.debug.print("{s} {s}\n\n", .{ command.name, command.usage });
        return 2;
    };
    var buffer: [65_536]u8 = undefined;
    var out = std.Io.File.stdout().writerStreaming(init.io, &buffer);
    const status = command.run(init, &args, &out.interface) catch |err| {
        if (err != error.Usage) return err;
        std.debug.print("usage: {s} {s}\n", .{ command.name, command.usage });
        return 2;
    };
    try out.interface.flush();
    return status;
}

fn named(name: []const u8) ?support.Command {
    return for (commands) |command| {
        if (support.is(command.name, name)) break command;
    } else null;
}

test {
    _ = commands;
}
