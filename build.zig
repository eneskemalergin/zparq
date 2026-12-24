//! Builds the `zparq` module, its unit tests, the example programs of the wiki, and the format
//! check.
//!
//! The module links the system's zstd, Brotli, LZ4, and libdeflate. The version of the package goes
//! into the files that a writer makes, so readers know the release.

const builtin = @import("builtin");
const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const suite = b.option(enum { all, public, internal }, "test-suite", "Unit tests to run: public (tests/), internal (tests beside the code in src/), or all (default)") orelse .all;
    const filter = b.option([]const u8, "test-filter", "Run only the unit tests whose names contain this text");
    const filters: []const []const u8 = if (filter) |text| &.{text} else &.{};

    const module = b.addModule("zparq", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    const options = b.addOptions();
    options.addOption([]const u8, "version", @import("build.zig.zon").version);
    module.linkSystemLibrary("zstd", .{});
    module.linkSystemLibrary("brotlidec", .{});
    module.linkSystemLibrary("brotlienc", .{});
    module.linkSystemLibrary("deflate", .{});
    module.linkSystemLibrary("lz4", .{});
    module.addOptions("build_options", options);

    const fmt_paths = if (comptime builtin.zig_version.minor >= 17)
        &[_]std.Build.LazyPath{ b.path("src"), b.path("tests"), b.path("examples"), b.path("build.zig"), b.path("build.zig.zon") }
    else
        &[_][]const u8{ "src", "tests", "examples", "build.zig", "build.zig.zon" };
    const fmt = b.addFmt(.{ .paths = fmt_paths, .check = true });
    b.step("fmt", "Fail when src/, tests/, examples/, or the build files are not zig fmt clean").dependOn(&fmt.step);

    const examples = b.step("examples", "Build the example programs of the wiki pages against this module");
    for ([_]struct { name: []const u8, root: []const u8 }{
        .{ .name = "examples", .root = "examples/main.zig" },
        .{ .name = "tables", .root = "examples/tables.zig" },
        .{ .name = "consumer", .root = "validation/consumer/main.zig" },
    }) |program| {
        const exe = b.addExecutable(.{
            .name = program.name,
            .root_module = b.createModule(.{
                .root_source_file = b.path(program.root),
                .target = target,
                .optimize = optimize,
                .imports = &.{.{ .name = "zparq", .module = module }},
            }),
        });
        examples.dependOn(&b.addInstallArtifact(exe, .{}).step);
    }
    const library = b.addLibrary(.{
        .name = "example",
        .linkage = .dynamic,
        .root_module = b.createModule(.{
            .root_source_file = b.path("examples/library.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "zparq", .module = module }},
        }),
    });
    examples.dependOn(&b.addInstallArtifact(library, .{}).step);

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
                .imports = &.{.{ .name = "zparq", .module = module }},
            }),
            .filters = filters,
        });
        test_step.dependOn(&b.addRunArtifact(public).step);
    }
}
