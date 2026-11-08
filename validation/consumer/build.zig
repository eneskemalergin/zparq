//! A project that depends on zparq as a user's would: run.sh fetches the
//! package into it from an archive of the repository's files, so only the
//! files `build.zig.zon` lists in `.paths` reach this build.

const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const zparq = b.dependency("zparq", .{ .target = target, .optimize = optimize });
    const exe = b.addExecutable(.{
        .name = "consumer",
        .root_module = b.createModule(.{
            .root_source_file = b.path("main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "zparq", .module = zparq.module("zparq") }},
        }),
    });
    b.installArtifact(exe);
    const run = b.addRunArtifact(exe);
    if (b.args) |args| run.addArgs(args);
    b.step("run", "Run the consumer").dependOn(&run.step);
}
