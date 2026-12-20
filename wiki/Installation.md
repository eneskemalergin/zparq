# Installation

zparq is a Zig package. It compiles into your program from source, and four C libraries for compressed pages come from your system. There is nothing to run and nothing to configure.

## What it needs

- Zig 0.16.0 or 0.17.1.
- Linux on x86-64 or ARM64. zparq is tested on x86-64 machines, and as an ARM64 program under the emulator QEMU: its unit tests, the values that it reads, and the bytes that it writes.
- The development packages of the codec libraries:

  | Library    | Fedora             | Debian and Ubuntu | For                     |
  | ---------- | ------------------ | ----------------- | ----------------------- |
  | libzstd    | `libzstd-devel`    | `libzstd-dev`     | Zstd                    |
  | Brotli     | `brotli-devel`     | `libbrotli-dev`   | Brotli                  |
  | LZ4        | `lz4-devel`        | `liblz4-dev`      | LZ4                     |
  | libdeflate | `libdeflate-devel` | `libdeflate-dev`  | Gzip and page checksums |

  All four are linked, whichever codecs your files use. Zstd and LZ4 also compress Arrow IPC. Snappy needs no package: zparq has its own encoder and decoder.

## Add it to a project

`zig init` makes a project with a `build.zig` and a `build.zig.zon`. In the second, point the dependencies at a copy of the zparq repository, and leave the other lines as they are:

```zig
.dependencies = .{
    .zparq = .{ .path = "../zparq" },
},
```

Then import its module in `build.zig`. This is a whole build file, for a program in `main.zig`:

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

The module links libc and the codec libraries itself, so a program that imports it needs nothing more.

## Choose the build mode

`zig build` makes a Debug build unless you ask for another one. It checks every index and every sum, and it takes 4 to 10 times as long to read a file:

| Mode          | Time to read a file | Checks       |
| ------------- | ------------------: | ------------ |
| `ReleaseFast` |                   1 | none         |
| `ReleaseSafe` |          2.2 to 2.6 | all of Zig's |
| `Debug`       |             4 to 10 | all of Zig's |

- The times are those of the program of [Getting started](Getting-Started) on three files of 18 to 50 MB, against `ReleaseFast`.
- Zig 0.17 spells the modes `fast`, `safe`, and `debug`.
- zparq checks what it reads from a file in every mode. A damaged file ends in a [named error](Errors) in `ReleaseFast` too.

## Choose the processor

Zig builds for the processor of the machine it runs on. A program that you hand to others should name a common one:

```sh
zig build -Doptimize=ReleaseFast -Dtarget=x86_64-linux -Dcpu=x86_64_v3
```

`x86_64_v3` is every processor with AVX2, which means most of them since 2015. `-Dcpu=baseline` runs on any x86-64 processor. zparq then reads files in 4 to 10% more time, since its loops use the widest vectors that the processor has.

`-Dtarget=aarch64-linux` builds for ARM64. On another machine it needs the codec libraries of that processor, in a folder that `--search-prefix` names. Keep LLVM for such a build, as Zig does by default: with `use_llvm = false`, the compiler of Zig 0.16 took more memory for the unit tests of zparq than a machine with 125 GB has.

## Check it

In a copy of the repository, run the unit tests, and build the example programs of this wiki:

```sh
zig build test
zig build examples
```

[Getting started](Getting-Started) runs two of these programs, and the other pages the rest.
