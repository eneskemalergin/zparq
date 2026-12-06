//! Test runner that times every unit test, in processor time, which other programs on the
//! machine do not stretch as they do elapsed time. Each test runs with a fresh testing
//! allocator and fails on a leak, like the default runner. One line per test
//! goes to stdout: result, microseconds, and name, separated by tabs. The exit
//! status is 1 when any test fails, leaks, or logs an error. `--seed=N` sets
//! the seed of the property tests' generators, as the default runner does for
//! `zig build test`; without it the seed is 0, which the budget stage uses.
//! `--only=TEXT` leaves out the tests whose names do not contain the text.

const builtin = @import("builtin");
const std = @import("std");
const Io = std.Io;
const testing = std.testing;

pub const std_options: std.Options = .{ .logFn = log };

var log_errors: usize = 0;
const runner_io: Io = Io.Threaded.global_single_threaded.io();

pub fn main(init: std.process.Init.Minimal) void {
    var args = init.args.iterate();
    _ = args.next();
    var only: []const u8 = "";
    while (args.next()) |arg| {
        if (std.mem.startsWith(u8, arg, "--seed=")) {
            testing.random_seed = std.fmt.parseUnsigned(u32, arg["--seed=".len..], 0) catch
                @panic("unable to parse --seed command line argument");
        } else if (std.mem.startsWith(u8, arg, "--only=")) {
            only = arg["--only=".len..];
        } else {
            @panic("unrecognized command line argument");
        }
    }
    var failed: usize = 0;
    var line: [1024]u8 = undefined;
    const stdout = Io.File.stdout();
    for (builtin.test_functions) |test_fn| {
        if (std.mem.indexOf(u8, test_fn.name, only) == null) continue;
        // Zig 0.17 replaced the testing allocator's struct literal with a
        // `SafeAllocator` that takes its backing allocator in `init`.
        if (comptime builtin.zig_version.minor >= 17) {
            testing.allocator_instance = .init(std.heap.page_allocator, .{});
        } else {
            testing.allocator_instance = .{};
        }
        testing.io_instance = .init(testing.allocator, .{ .argv0 = .init(init.args), .environ = init.environ });
        testing.log_level = .warn;
        testing.environ = init.environ;
        const errors_before = log_errors;
        const started = Io.Timestamp.now(runner_io, .cpu_process);
        const outcome: []const u8 = if (test_fn.func()) |_| "pass" else |err| switch (err) {
            error.SkipZigTest => "skip",
            else => "fail",
        };
        const elapsed = started.untilNow(runner_io, .cpu_process).toMicroseconds();
        testing.io_instance.deinit();
        // Zig 0.17's `deinit` returns the number of leaks; Zig 0.16's returns `.leak` or `.ok`.
        const leaked = if (comptime builtin.zig_version.minor >= 17)
            testing.allocator_instance.deinit() != 0
        else
            testing.allocator_instance.deinit() == .leak;
        const result = if (leaked) "leak" else if (log_errors != errors_before and std.mem.eql(u8, outcome, "pass")) "logged-error" else outcome;
        if (!std.mem.eql(u8, result, "pass") and !std.mem.eql(u8, result, "skip")) failed += 1;
        const text = std.fmt.bufPrint(&line, "{s}\t{d}\t{s}\n", .{ result, elapsed, test_fn.name }) catch continue;
        stdout.writeStreamingAll(runner_io, text) catch {};
    }
    if (failed != 0) std.process.exit(1);
}

/// The hook that `std.testing.fuzz` calls. This runner never builds in fuzz mode,
/// so each target runs over its seed corpus once, inside the test that calls it,
/// and the test's time includes that run. Fuzzing itself is the default runner's.
pub fn fuzz(
    context: anytype,
    comptime testOne: fn (context: @TypeOf(context), smith: *testing.Smith) anyerror!void,
    options: testing.FuzzInputOptions,
) anyerror!void {
    for (options.corpus) |input| {
        var smith: testing.Smith = .{ .in = input };
        try testOne(context, &smith);
    }
}

// Zig 0.17's `zig fmt` rewrites `@intFromEnum` to `@backingInt`, which Zig 0.16
// cannot compile. This runner is its own test root, so it keeps a copy of the
// shim that the validation package uses.
// zig fmt: off
fn enumToInt(e: anytype) @typeInfo(@TypeOf(e)).@"enum".tag_type {
    return @intFromEnum(e);
}
// zig fmt: on

pub fn log(
    comptime level: std.log.Level,
    comptime scope: @EnumLiteral(),
    comptime format: []const u8,
    args: anytype,
) void {
    if (enumToInt(level) <= enumToInt(std.log.Level.err)) log_errors +|= 1;
    if (enumToInt(level) <= enumToInt(testing.log_level)) {
        std.debug.print("[" ++ @tagName(scope) ++ "] (" ++ @tagName(level) ++ "): " ++ format ++ "\n", args);
    }
}
