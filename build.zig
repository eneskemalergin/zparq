//! Builds the `zparq` module, runs its unit tests, and checks the formatting of
//! the shipped sources and build files.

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
    // The package version from build.zig.zon, which the writer stamps into each
    // file's `created_by` so readers can recognise the release that wrote it.
    const options = b.addOptions();
    options.addOption([]const u8, "version", @import("build.zig.zon").version);
    // Zstd pages are coded by the system libzstd, Brotli pages by
    // libbrotlidec and libbrotlienc, LZ4 pages by liblz4, and gzip pages are
    // inflated and deflated by libdeflate.
    module.linkSystemLibrary("zstd", .{});
    module.linkSystemLibrary("brotlidec", .{});
    module.linkSystemLibrary("brotlienc", .{});
    module.linkSystemLibrary("deflate", .{});
    module.linkSystemLibrary("lz4", .{});
    // Snappy pages are decoded by snappy 1.2.2 compiled into the module by
    // default, or by the system libsnappy with `-Dsnappy=system`. The default
    // build fetches the `snappy` dependency of build.zig.zon, the release tarball
    // (SHA-256 90f74bc1fbf78a6c56b3c4a082a05103b3a56bb17bca1a27e052ea11723292dc);
    // the system build fetches nothing. A shared library built with default
    // symbol visibility keeps calls between its own functions out of line,
    // which slows Snappy decoding; the vendored build avoids that.
    const snappy = b.option(enum { system, vendored }, "snappy", "Snappy decoder: snappy 1.2.2 fetched from build.zig.zon and compiled in (default), or the system libsnappy") orelse .vendored;
    options.addOption(bool, "snappy_parts", snappy == .vendored);
    module.addOptions("build_options", options);
    switch (snappy) {
        .system => module.linkSystemLibrary("snappy", .{}),
        .vendored => if (b.lazyDependency("snappy", .{})) |upstream| {
            // The public header is the one upstream's CMake build generates.
            const public_header = b.addConfigHeader(.{
                .style = .{ .cmake = upstream.path("snappy-stubs-public.h.in") },
                .include_path = "snappy-stubs-public.h",
            }, .{
                .PROJECT_VERSION_MAJOR = 1,
                .PROJECT_VERSION_MINOR = 2,
                .PROJECT_VERSION_PATCH = 2,
                .HAVE_SYS_UIO_H_01 = 1,
            });
            const common = [_][]const u8{ "-std=c++17", "-fno-exceptions", "-fno-rtti", "-fno-semantic-interposition", "-DHAVE_BUILTIN_CTZ=1", "-DHAVE_BUILTIN_EXPECT=1", "-DHAVE_BUILTIN_PREFETCH=1", "-DHAVE_ATTRIBUTE_ALWAYS_INLINE=1" };
            const flags = b.dupeStrings(if (optimize == @TypeOf(optimize).Debug) &common else &(common ++ [_][]const u8{"-DNDEBUG"}));
            module.addConfigHeader(public_header);
            module.addIncludePath(upstream.path("."));
            module.addCSourceFiles(.{
                .root = upstream.path("."),
                .files = &.{ "snappy-sinksource.cc", "snappy-stubs-internal.cc", "snappy-c.cc" },
                .flags = flags,
                .language = .cpp,
            });
            // Takes the place of snappy.cc, which it includes.
            module.addCSourceFiles(.{ .files = &.{"src/snappy_build.cc"}, .flags = flags, .language = .cpp });
        },
    }
    // Snappy reads a block in pieces only through its C++ interface.
    module.addCSourceFiles(.{ .files = &.{"src/snappy_pieces.cc"}, .flags = &.{ "-std=c++17", "-fno-exceptions", "-fno-rtti" }, .language = .cpp });
    module.link_libcpp = true;

    // Zig 0.17 takes the paths of a format step as LazyPath values; Zig 0.16 takes strings.
    const fmt_paths = if (comptime builtin.zig_version.minor >= 17)
        &[_]std.Build.LazyPath{ b.path("src"), b.path("tests"), b.path("examples"), b.path("build.zig"), b.path("build.zig.zon") }
    else
        &[_][]const u8{ "src", "tests", "examples", "build.zig", "build.zig.zon" };
    const fmt = b.addFmt(.{ .paths = fmt_paths, .check = true });
    b.step("fmt", "Fail when src/, tests/, examples/, or the build files are not zig fmt clean").dependOn(&fmt.step);

    // The example programs of the wiki pages, built against this module and installed
    // in zig-out/bin. They are not part of the package: a consumer does not need them.
    const examples = b.step("examples", "Build the example programs of the wiki pages against this module");
    for ([_]struct { name: []const u8, root: []const u8 }{
        .{ .name = "examples", .root = "examples/main.zig" },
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
