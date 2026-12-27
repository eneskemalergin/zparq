//! Runs a program and appends a line to a file, with its peak memory in KiB and its processor time
//! and wall time in microseconds. zebrac, which runs the benchmarks, does not measure these.
//!
//!     usage FILE /PATH/TO/PROGRAM [ARG...]
//!
//! The program starts from this small process, so its peak memory is not that of the benchmark
//! script. The exit status is that of the program, or 127 if it could not start.

const builtin = @import("builtin");
const std = @import("std");
const linux = std.os.linux;

pub fn main(init: std.process.Init.Minimal) noreturn {
    const argv = init.args.vector;
    if (argv.len < 3) end("usage: usage FILE PROGRAM [ARG...]\n");
    const start = micros();
    const child = linux.fork();
    if (linux.errno(child) != .SUCCESS) end("usage: cannot fork\n");
    if (child == 0) {
        _ = linux.execve(argv[2], @ptrCast(argv.ptr + 2), @ptrCast(init.environ.block.slice.ptr));
        end("usage: the program did not start\n");
    }
    var raw: if (builtin.zig_version.minor >= 17) i32 else u32 = 0;
    var used: linux.rusage = undefined;
    while (linux.errno(linux.wait4(@intCast(child), &raw, 0, &used)) == .INTR) {}
    const status: u32 = @bitCast(raw);
    const wall = micros() - start;

    const file = linux.open(argv[1], .{ .ACCMODE = .WRONLY, .CREAT = true, .APPEND = true }, 0o644);
    if (linux.errno(file) != .SUCCESS) end("usage: cannot open the file\n");
    var buffer: [96]u8 = undefined;
    const processor = (used.utime.sec + used.stime.sec) * 1_000_000 + used.utime.usec + used.stime.usec;
    const line = std.fmt.bufPrint(&buffer, "{d}\t{d}\t{d}\n", .{ used.maxrss, processor, wall }) catch unreachable;
    if (linux.write(@intCast(file), line.ptr, line.len) != line.len) end("usage: cannot write the file\n");
    linux.exit_group(if (linux.W.IFEXITED(status)) linux.W.EXITSTATUS(status) else 128);
}

fn micros() i64 {
    var now: linux.timespec = undefined;
    _ = linux.clock_gettime(.MONOTONIC, &now);
    return now.sec * 1_000_000 + @divTrunc(now.nsec, 1000);
}

fn end(message: []const u8) noreturn {
    _ = linux.write(2, message.ptr, message.len);
    linux.exit_group(127);
}
