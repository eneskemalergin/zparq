//! Builds the Zig scanner over Apache Arrow C++ libparquet from the PyArrow wheel.

const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const pyarrow_path = b.option(
        []const u8,
        "pyarrow",
        "Absolute path of the pyarrow package directory",
    ) orelse @panic("-Dpyarrow=PATH is required: the absolute path of the pyarrow package directory");
    if (!std.fs.path.isAbsolute(pyarrow_path)) @panic("-Dpyarrow must be an absolute path");
    const pyarrow: std.Build.LazyPath = .{ .cwd_relative = pyarrow_path };

    // g++ matches the toolchain that built the PyArrow libparquet wheel.
    const shim = b.addSystemCommand(&.{
        "g++", "-shared", "-fPIC", "-O3", "-std=c++20", "-DNDEBUG",
    });
    shim.addArg("-I");
    shim.addDirectoryArg(pyarrow.path(b, "include"));
    shim.addFileArg(b.path("src/scan.cpp"));
    const so = shim.addPrefixedOutputFileArg("-o", "libarrow_cpp_zig_scan.so");
    shim.addArg("-L");
    shim.addDirectoryArg(pyarrow);
    shim.addArg("-l:libparquet.so.2500");
    shim.addArg("-l:libarrow.so.2500");
    shim.addPrefixedDirectoryArg("-Wl,-rpath,", pyarrow);
    shim.addArg("-pthread");
    shim.addArg("-Wl,-soname,libarrow_cpp_zig_scan.so");

    const exe = b.addExecutable(.{
        .name = "arrow-cpp-zig-scan",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    exe.root_module.addLibraryPath(so.dirname());
    exe.root_module.linkSystemLibrary("arrow_cpp_zig_scan", .{ .use_pkg_config = .no });
    exe.step.dependOn(&shim.step);
    // zig-out/bin holds both the executable and libarrow_cpp_zig_scan.so.
    exe.root_module.addRPathSpecial("$ORIGIN");
    b.installArtifact(exe);
    b.getInstallStep().dependOn(&b.addInstallBinFile(so, "libarrow_cpp_zig_scan.so").step);
}
