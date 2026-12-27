//! Builds the programs for validation: one program with all commands, the C library for the Python
//! checks, the tests of the program, and the unit tests of zparq with timing or for coverage. The
//! root build does not use this file.
//!
//! The program is compiled once and installed under several names, which `program.zig` reads. The
//! unit tests have the same root files as in the root `build.zig`, so a change must be made in
//! both. The timed tests have their own runner. Coverage needs the debug information of the LLVM
//! backend. LLVM is also used for every processor but x86-64, because Zig's own ARM64 backend can
//! use up all memory.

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

    const timed = optimize == @TypeOf(optimize).ReleaseFast;
    const program = b.addExecutable(.{
        .name = "zparq-validate",
        .root_module = b.createModule(.{
            .root_source_file = b.path("program.zig"),
            .target = target,
            .optimize = optimize,
            .strip = timed,
            .imports = &imports,
        }),
    });
    b.installArtifact(program);
    for ([_][]const u8{ "zparq-dump", "zparq-record-write", "zparq-stream", "zparq-table", "validate" }) |name| {
        b.getInstallStep().dependOn(&b.addInstallBinFile(program.getEmittedBin(), name).step);
    }
    if (!timed) b.installArtifact(b.addLibrary(.{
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
    const validate_test = b.step("validate-test", "Run the tests of the program, and compile the structs that must be refused");
    validate_test.dependOn(&b.addRunArtifact(validator_tests).step);
    for ([_][2][]const u8{
        .{ "itself", "the struct refused.Tree contains itself, so its columns cannot be listed" },
        .{ "each_other", "the struct refused.Parent contains itself, so its columns cannot be listed" },
        .{ "flags", "the packed struct refused.Flags cannot be a column; use an integer of the same size" },
        .{ "unaligned", "the field b of refused.Unaligned is not aligned for its type" },
        .{ "odd_integer", "unsupported column type u7; docs/api.md lists the supported types" },
        .{ "writable", "unsupported column type []u8; docs/api.md lists the supported types" },
        .{ "array", "unsupported column type [3]f32; docs/api.md lists the supported types" },
        .{ "open_enum", "unsupported column type refused.Open; docs/api.md lists the supported types" },
        .{ "nothing", "unsupported column type refused.Nothing; docs/api.md lists the supported types" },
        .{ "number", "a row must be a struct with one field per column, not i32" },
    }) |refusal| {
        const options = b.addOptions();
        options.addOption([]const u8, "row", refusal[0]);
        const table = b.addObject(.{
            .name = refusal[0],
            .root_module = b.createModule(.{ .root_source_file = b.path("unit/refused.zig"), .target = target, .optimize = optimize, .imports = &imports }),
        });
        table.root_module.addOptions("options", options);
        table.expect_errors = .{ .contains = refusal[1] };
        validate_test.dependOn(&table.step);
    }

    const timing = b.step("unit-timing", "Install the unit tests built with the timing runner");
    const coverage = b.step("unit-coverage", "Install the unit tests built by LLVM, for kcov and for other processors");
    const runner: std.Build.Step.Compile.TestRunner = .{ .path = b.path("unit/timing_runner.zig"), .mode = .simple };
    for ([_]bool{ false, true }) |for_coverage| {
        const use_llvm = for_coverage or target.result.cpu.arch != .x86_64;
        const internal = b.addTest(.{
            .name = "internal",
            .root_module = zparq,
            .test_runner = if (for_coverage) null else runner,
            .use_llvm = use_llvm,
        });
        const public = b.addTest(.{
            .name = "public",
            .root_module = b.createModule(.{ .root_source_file = dependency.path("tests/root.zig"), .target = target, .optimize = optimize, .imports = &imports }),
            .test_runner = if (for_coverage) null else runner,
            .use_llvm = use_llvm,
        });
        const step = if (for_coverage) coverage else timing;
        const directory: std.Build.InstallDir = .{ .custom = if (for_coverage) "coverage" else "timing" };
        step.dependOn(&b.addInstallArtifact(internal, .{ .dest_dir = .{ .override = directory } }).step);
        step.dependOn(&b.addInstallArtifact(public, .{ .dest_dir = .{ .override = directory } }).step);
    }
}
