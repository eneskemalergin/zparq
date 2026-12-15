//! Builds what validation runs: the adapters that drive the zparq public
//! module for the checks in `checks/`, the in-process validator, and the unit
//! tests again, timed or for coverage. The root build knows nothing of this.

const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const dependency = b.dependency("zparq", .{ .target = target, .optimize = optimize });
    const zparq = dependency.module("zparq");
    // The unit tests make their random tables with the same file.
    const random_arrays = b.createModule(.{
        .root_source_file = dependency.path("tests/random_arrays.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{.{ .name = "zparq", .module = zparq }},
    });
    const imports: []const std.Build.Module.Import = &.{ .{ .name = "zparq", .module = zparq }, .{ .name = "random_arrays", .module = random_arrays } };

    // One program, compiled once (zparq is compiled once per program otherwise), and
    // installed under each name it runs as: the adapters and the validator. See
    // program.zig.
    const program = b.addExecutable(.{
        .name = "zparq-validate",
        .root_module = b.createModule(.{
            .root_source_file = b.path("program.zig"),
            .target = target,
            .optimize = optimize,
            .strip = optimize == @TypeOf(optimize).ReleaseFast,
            .imports = imports,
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
            .root_source_file = b.path("adapters/arrow_bridge.zig"),
            .target = target,
            .optimize = optimize,
            .imports = imports,
        }),
    }));

    const validator_tests = b.addTest(.{
        .root_module = b.createModule(.{ .root_source_file = b.path("validate.zig"), .target = target, .optimize = optimize, .imports = imports }),
    });
    b.step("validate-test", "Run the validator's own tests").dependOn(&b.addRunArtifact(validator_tests).step);

    // The unit tests, once with the timing runner and once with the LLVM
    // backend, whose line tables kcov reads. The root build.zig defines the same
    // test roots for `zig build test`; a change to either is made in both.
    const timing = b.step("unit-timing", "Install the unit tests built with the timing runner");
    const coverage = b.step("unit-coverage", "Install the unit tests built for kcov");
    const runner: std.Build.Step.Compile.TestRunner = .{ .path = b.path("unit/timing_runner.zig"), .mode = .simple };
    for ([_]bool{ false, true }) |for_coverage| {
        const internal = b.addTest(.{
            .name = "internal",
            // The zparq module itself, so its tests link what the root build links.
            .root_module = zparq,
            .test_runner = if (for_coverage) null else runner,
            .use_llvm = for_coverage,
        });
        const public = b.addTest(.{
            .name = "public",
            .root_module = b.createModule(.{ .root_source_file = dependency.path("tests/root.zig"), .target = target, .optimize = optimize, .imports = imports }),
            .test_runner = if (for_coverage) null else runner,
            .use_llvm = for_coverage,
        });
        const step = if (for_coverage) coverage else timing;
        const directory: std.Build.InstallDir = .{ .custom = if (for_coverage) "coverage" else "timing" };
        step.dependOn(&b.addInstallArtifact(internal, .{ .dest_dir = .{ .override = directory } }).step);
        step.dependOn(&b.addInstallArtifact(public, .{ .dest_dir = .{ .override = directory } }).step);
    }
}
