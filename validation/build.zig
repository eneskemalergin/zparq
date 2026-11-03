//! Builds what validation runs: the adapters that drive the zarrow public
//! module for the checks in `checks/`, the in-process validator, and the unit
//! tests again, timed or for coverage. The root build knows nothing of this.

const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const dependency = b.dependency("zarrow", .{ .target = target, .optimize = optimize });
    const zarrow = dependency.module("zarrow");
    const imports: []const std.Build.Module.Import = &.{.{ .name = "zarrow", .module = zarrow }};

    // One program, compiled once (zarrow is compiled once per program otherwise), and
    // installed under each name it runs as: the adapters and the validator. See
    // zarrow-validate.zig.
    const program = b.addExecutable(.{
        .name = "zarrow-validate",
        .root_module = b.createModule(.{
            .root_source_file = b.path("zarrow-validate.zig"),
            .target = target,
            .optimize = optimize,
            .strip = optimize == .ReleaseFast,
            .imports = imports,
        }),
    });
    b.installArtifact(program);
    for ([_][]const u8{ "zarrow-dump", "zarrow-rewrite", "zarrow-ingest", "zarrow-stream", "validate" }) |name| {
        b.getInstallStep().dependOn(&b.addInstallBinFile(program.getEmittedBin(), name).step);
    }
    b.installArtifact(b.addLibrary(.{
        .name = "zarrow_interop",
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
            .root_module = internalModule(b, dependency.path("src/root.zig"), target, optimize),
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

/// `src/` as its own module, linked as the root build links the zarrow module.
fn internalModule(b: *std.Build, root: std.Build.LazyPath, target: std.Build.ResolvedTarget, optimize: std.builtin.OptimizeMode) *std.Build.Module {
    const module = b.createModule(.{ .root_source_file = root, .target = target, .optimize = optimize, .link_libc = true });
    module.linkSystemLibrary("zstd", .{});
    module.linkSystemLibrary("brotlidec", .{});
    module.linkSystemLibrary("deflate", .{});
    module.linkSystemLibrary("snappy", .{});
    module.linkSystemLibrary("lz4", .{});
    return module;
}
