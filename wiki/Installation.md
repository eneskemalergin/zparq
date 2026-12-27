# Installation

zparq is a Zig package that compiles from source into your program. It links four C libraries for compression, which come from your system.

## Requirements

- Zig 0.16.0 or 0.17.1.
- Linux on x86-64 or ARM64. The ARM64 build is tested under QEMU, not on real hardware.
- The development packages of the compression libraries:

  | Library    | Fedora             | Debian, Ubuntu   | Arch         | For    |
  | ---------- | ------------------ | ---------------- | ------------ | ------ |
  | libzstd    | `libzstd-devel`    | `libzstd-dev`    | `zstd`       | Zstd   |
  | Brotli     | `brotli-devel`     | `libbrotli-dev`  | `brotli`     | Brotli |
  | LZ4        | `lz4-devel`        | `liblz4-dev`     | `lz4`        | LZ4    |
  | libdeflate | `libdeflate-devel` | `libdeflate-dev` | `libdeflate` | Gzip   |

  All four are always linked, whichever codecs your files use. libdeflate also computes page checksums. Snappy needs no library.

## Add it to a project

In a project made with `zig init`, fetch a release:

```sh
zig fetch --save git+https://github.com/eneskemalergin/zparq#v0.4.0
```

This writes the address and the hash of zparq into `build.zig.zon`. To work on a local copy instead, name its path there: `.zparq = .{ .path = "../zparq" }`.

Then import the module in `build.zig`. This is a complete build file for a program in `main.zig`:

```zig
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
}
```

The module links libc and the compression libraries itself.

## Choose the build mode

`zig build` makes a Debug build by default, which reads files 4 to 10 times slower than a release build:

| Mode          | Time to read a file | Checks       |
| ------------- | ------------------: | ------------ |
| `ReleaseFast` |                   1 | none         |
| `ReleaseSafe` |          2.2 to 2.6 | all of Zig's |
| `Debug`       |             4 to 10 | all of Zig's |

- The times are relative to `ReleaseFast`, for the program that reads every column in [Getting started](Getting-Started#read-every-column), on three files of 18 to 50 MB.
- Zig 0.17 calls the modes `fast`, `safe`, and `debug`.
- zparq validates what it reads in every mode, so a damaged file returns an [error](Errors) in `ReleaseFast` too.

## Choose the processor

Zig builds for the processor of the machine it runs on. If other people will run your program, name a more common one:

```sh
zig build -Doptimize=ReleaseFast -Dtarget=x86_64-linux -Dcpu=x86_64_v3
```

`x86_64_v3` covers processors with AVX2, which is most of them since 2015. `-Dcpu=baseline` runs on any x86-64 processor, and zparq then takes 4 to 10% longer to read a file.

`-Dtarget=aarch64-linux` builds for ARM64. On another machine, you also need the compression libraries for ARM64, in a folder that you name with `--search-prefix`. Build with LLVM, which is the default: the ARM64 backend of Zig 0.16 itself can use up all the memory of the machine.

## Try it

In a copy of the repository, run the unit tests and build the example programs that this wiki uses:

```sh
zig build test
zig build examples
```
