//! Test runner that times each unit test in processor time, which other programs on the machine do
//! not stretch as they do elapsed time. A test gets a fresh testing allocator, and fails when it
//! leaks or logs an error. Each has a line with its result, its microseconds, and its name.
//!
//! `--seed=N` is the seed of the property tests, 0 by default, and `--only=TEXT` runs the tests
//! that have the text in their names. `std.testing.fuzz` calls `fuzz`, which runs a target once for
//! each input of its corpus.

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
        if (std.mem.cutPrefix(u8, arg, "--seed=")) |seed| {
            testing.random_seed = std.fmt.parseUnsigned(u32, seed, 0) catch @panic("--seed takes a number");
        } else only = std.mem.cutPrefix(u8, arg, "--only=") orelse @panic("the options are --seed=N and --only=TEXT");
    }
    var failed: usize = 0;
    var line: [1024]u8 = undefined;
    const stdout = Io.File.stdout();
    for (builtin.test_functions) |test_fn| {
        if (std.mem.indexOf(u8, test_fn.name, only) == null) continue;
        if (comptime builtin.zig_version.minor >= 17) {
            testing.allocator_instance = .init(std.heap.page_allocator, .{});
        } else {
            testing.allocator_instance = .{};
        }
        testing.io_instance = .init(testing.allocator, .{ .argv0 = .init(init.args), .environ = init.environ });
        testing.environ = init.environ;
        const errors_before = log_errors;
        const started = Io.Timestamp.now(runner_io, .cpu_process);
        const outcome: []const u8 = if (test_fn.func()) |_| "pass" else |err| switch (err) {
            error.SkipZigTest => "skip",
            else => "fail",
        };
        const elapsed = started.untilNow(runner_io, .cpu_process).toMicroseconds();
        testing.io_instance.deinit();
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

pub fn log(comptime level: std.log.Level, comptime scope: @EnumLiteral(), comptime format: []const u8, args: anytype) void {
    switch (level) {
        .err => log_errors +|= 1,
        .warn => {},
        .info, .debug => return,
    }
    std.debug.print("[" ++ @tagName(scope) ++ "] (" ++ @tagName(level) ++ "): " ++ format ++ "\n", args);
}
