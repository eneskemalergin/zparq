//! Builds the zarrow scanner for the Kikkon column-scan cases.

const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const zarrow = b.dependency("zarrow", .{ .target = target, .optimize = optimize });
    const exe = b.addExecutable(.{
        .name = "parquet_scan",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "zarrow", .module = zarrow.module("zarrow") }},
        }),
    });
    b.installArtifact(exe);
}
