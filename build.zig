//! Builds the `zarrow` module, runs its unit tests, and checks the formatting of
//! the shipped sources and build files.

const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const suite = b.option(enum { all, public, internal }, "test-suite", "Unit tests to run: public (tests/), internal (tests beside the code in src/), or all (default)") orelse .all;
    const filter = b.option([]const u8, "test-filter", "Run only the unit tests whose names contain this text");
    const filters: []const []const u8 = if (filter) |text| &.{text} else &.{};

    const module = b.addModule("zarrow", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    // Zstd pages are decoded by the system libzstd, Brotli pages by
    // libbrotlidec, Snappy pages by libsnappy, LZ4 pages by liblz4, and gzip
    // pages are inflated and deflated by libdeflate.
    module.linkSystemLibrary("zstd", .{});
    module.linkSystemLibrary("brotlidec", .{});
    module.linkSystemLibrary("deflate", .{});
    module.linkSystemLibrary("snappy", .{});
    module.linkSystemLibrary("lz4", .{});

    const fmt = b.addFmt(.{ .paths = &.{ "src", "tests", "build.zig", "build.zig.zon" }, .check = true });
    b.step("fmt", "Fail when src/, tests/, or the build files are not zig fmt clean").dependOn(&fmt.step);

    const test_step = b.step("test", "Run the unit tests in src/ and tests/");
    if (suite != .public) {
        const internal = b.addTest(.{ .root_module = module, .filters = filters });
        test_step.dependOn(&b.addRunArtifact(internal).step);
    }
    if (suite != .internal) {
        const public = b.addTest(.{
            .root_module = b.createModule(.{
                .root_source_file = b.path("tests/root.zig"),
                .target = target,
                .optimize = optimize,
                .imports = &.{.{ .name = "zarrow", .module = module }},
            }),
            .filters = filters,
        });
        test_step.dependOn(&b.addRunArtifact(public).step);
    }
}
