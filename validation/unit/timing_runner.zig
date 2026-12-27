//! A test runner that measures the processor time of each unit test, which is less sensitive to
//! other programs than elapsed time. Each test gets a new testing allocator, and fails if it leaks
//! or logs an error. The output has one line per test, with its result, its time in microseconds,
//! and its name.
//!
//! `--seed=N` sets the seed of the property tests, 0 by default, and `--only=TEXT` selects tests by
//! name. With `--limits`, a test fails if it takes more than 250 ms three times in a row, and the
//! suite if it takes more than 10 s. `std.testing.fuzz` calls `fuzz`, which runs a target once for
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
    var most: u64 = std.math.maxInt(u64);
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--limits")) {
            most = 250_000;
        } else if (std.mem.cutPrefix(u8, arg, "--seed=")) |seed| {
            testing.random_seed = std.fmt.parseUnsigned(u32, seed, 0) catch @panic("--seed takes a number");
        } else only = std.mem.cutPrefix(u8, arg, "--only=") orelse @panic("the options are --seed=N, --only=TEXT, and --limits");
    }
    var failed: usize = 0;
    var tests: usize = 0;
    var total: u64 = 0;
    for (builtin.test_functions) |test_fn| {
        if (std.mem.indexOf(u8, test_fn.name, only) == null) continue;
        var outcome = run(test_fn, init);
        for (0..2) |_| if (outcome.passed() and outcome.microseconds > most) {
            outcome = run(test_fn, init);
        };
        if (outcome.passed() and outcome.microseconds > most) outcome.result = "over 250 ms";
        if (!outcome.passed()) failed += 1;
        tests += 1;
        total += outcome.microseconds;
        say("{s}\t{d}\t{s}\n", .{ outcome.result, outcome.microseconds, test_fn.name });
    }
    if (total > 40 *| most) {
        failed += 1;
        say("over 10 s\t{d}\tthe suite\n", .{total});
    }
    say("tests={d} failures={d} milliseconds={d}\n", .{ tests, failed, total / 1000 });
    if (failed != 0 or tests == 0) std.process.exit(1);
}

fn say(comptime format: []const u8, args: anytype) void {
    var line: [1024]u8 = undefined;
    Io.File.stdout().writeStreamingAll(runner_io, std.fmt.bufPrint(&line, format, args) catch return) catch {};
}

const Outcome = struct {
    result: []const u8,
    microseconds: u64,

    fn passed(outcome: Outcome) bool {
        return std.mem.eql(u8, outcome.result, "pass") or std.mem.eql(u8, outcome.result, "skip");
    }
};

fn run(test_fn: std.builtin.TestFn, init: std.process.Init.Minimal) Outcome {
    if (comptime builtin.zig_version.minor >= 17) {
        testing.allocator_instance = .init(std.heap.page_allocator, .{});
    } else {
        testing.allocator_instance = .{};
    }
    testing.io_instance = .init(testing.allocator, .{ .argv0 = .init(init.args), .environ = init.environ });
    testing.environ = init.environ;
    const errors_before = log_errors;
    const started = Io.Timestamp.now(runner_io, .cpu_process);
    const result: []const u8 = if (test_fn.func()) |_| "pass" else |err| switch (err) {
        error.SkipZigTest => "skip",
        else => "fail",
    };
    const elapsed = started.untilNow(runner_io, .cpu_process).toMicroseconds();
    testing.io_instance.deinit();
    const leaked = if (comptime builtin.zig_version.minor >= 17)
        testing.allocator_instance.deinit() != 0
    else
        testing.allocator_instance.deinit() == .leak;
    return .{
        .result = if (leaked) "leak" else if (log_errors != errors_before and std.mem.eql(u8, result, "pass")) "logged-error" else result,
        .microseconds = @intCast(elapsed),
    };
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
