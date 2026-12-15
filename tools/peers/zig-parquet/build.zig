//! Builds the stream program over the pinned zig-parquet source.

const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const parquet_dep = b.dependency("parquet", .{
        .target = target,
        .optimize = optimize,
        .codecs = @as([]const u8, "c-only"),
    });

    const exe = b.addExecutable(.{
        .name = "zig-parquet-stream",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    exe.root_module.addImport("parquet", parquet_dep.module("parquet"));
    b.installArtifact(exe);
}
