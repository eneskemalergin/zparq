//! Builds what validation runs: one program for all commands, the C library for the Python checks,
//! the tests of the program, and the unit tests of zparq again, timed or for coverage. The root
//! build knows nothing of it.
//!
//! The program is compiled once and installed under each name that it runs as, which `program.zig`
//! reads. The unit tests have the roots of the root `build.zig`, so a change to one is made in
//! both. The timed ones have a runner of their own, and kcov reads the line tables of the LLVM
//! backend.

const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const dependency = b.dependency("zparq", .{ .target = target, .optimize = optimize });
    const zparq = dependency.module("zparq");
    var imports: [3]std.Build.Module.Import = .{ .{ .name = "zparq", .module = zparq }, undefined, undefined };
    for (imports[1..], [_][]const u8{ "cells", "random_arrays" }) |*import, name| import.* = .{ .name = name, .module = b.createModule(.{
        .root_source_file = dependency.path(b.fmt("tests/{s}.zig", .{name})),
        .target = target,
        .optimize = optimize,
        .imports = imports[0..1],
    }) };

    const program = b.addExecutable(.{
        .name = "zparq-validate",
        .root_module = b.createModule(.{
            .root_source_file = b.path("program.zig"),
            .target = target,
            .optimize = optimize,
            .strip = optimize == @TypeOf(optimize).ReleaseFast,
            .imports = &imports,
        }),
    });
    b.installArtifact(program);
    for ([_][]const u8{ "zparq-dump", "zparq-rewrite", "zparq-record-write", "zparq-ingest", "zparq-stream", "zparq-ipc-write", "zparq-ipc-rewrite", "zparq-prune", "zparq-table", "validate" }) |name| {
        b.getInstallStep().dependOn(&b.addInstallBinFile(program.getEmittedBin(), name).step);
    }
    b.installArtifact(b.addLibrary(.{
        .name = "zparq_interop",
        .linkage = .dynamic,
        .root_module = b.createModule(.{
            .root_source_file = b.path("arrow_bridge.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &imports,
        }),
    }));

    const validator_tests = b.addTest(.{
        .root_module = b.createModule(.{ .root_source_file = b.path("program.zig"), .target = target, .optimize = optimize, .imports = &imports }),
    });
    b.step("validate-test", "Run the tests of the program").dependOn(&b.addRunArtifact(validator_tests).step);

    const timing = b.step("unit-timing", "Install the unit tests built with the timing runner");
    const coverage = b.step("unit-coverage", "Install the unit tests built for kcov");
    const runner: std.Build.Step.Compile.TestRunner = .{ .path = b.path("unit/timing_runner.zig"), .mode = .simple };
    for ([_]bool{ false, true }) |for_coverage| {
        const internal = b.addTest(.{
            .name = "internal",
            .root_module = zparq,
            .test_runner = if (for_coverage) null else runner,
            .use_llvm = for_coverage,
        });
        const public = b.addTest(.{
            .name = "public",
            .root_module = b.createModule(.{ .root_source_file = dependency.path("tests/root.zig"), .target = target, .optimize = optimize, .imports = &imports }),
            .test_runner = if (for_coverage) null else runner,
            .use_llvm = for_coverage,
        });
        const step = if (for_coverage) coverage else timing;
        const directory: std.Build.InstallDir = .{ .custom = if (for_coverage) "coverage" else "timing" };
        step.dependOn(&b.addInstallArtifact(internal, .{ .dest_dir = .{ .override = directory } }).step);
        step.dependOn(&b.addInstallArtifact(public, .{ .dest_dir = .{ .override = directory } }).step);
    }
}
