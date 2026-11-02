# Comparison tools

Installs the pinned peers that [validation](../validation/README.md) and the [benchmarks](../bench/README.md) compare zarrow with. Using zarrow needs none of them.

```bash
bash tools/install.sh status                 # pinned version and state of each peer
bash tools/install.sh build all --jobs 4     # build what is missing or changed
bash tools/install.sh check all              # receipts, links, and smoke checks, offline
```

## Peers

- `python`: PyArrow and DuckDB in a virtual environment; `tools/bin/peer-python` runs it. The reference readers, and the writers of the test and benchmark inputs.
- `parquet-rs`: `parquet-rs-scan` and `parquet-rs-dump`, built from `peers/parquet-rs` with its `Cargo.lock`. The dump is validation's second, independent value oracle.
- `arrow-cpp`: `arrow-cpp-scan`, `arrow-cpp-batches`, and `arrow-cpp-rewrite`, built against the libparquet of the PyArrow wheel.
- `arrow-cpp-zig`: `arrow-cpp-zig-scan`, the same libparquet column reader driven from Zig.
- `parquet-glib`: `parquet-glib-scan`, against Arrow 23's C API from Fedora packages, extracted, not installed.
- `zig-parquet`: `zig-parquet-scan` and `zig-parquet-c-scan`, with its Zig and its C codecs.
- `parquet-testing`: the Apache Parquet test files, validation's conformance corpus.
- `kcov`: line coverage of the unit tests, built against the system's libdw.

Every scanner prints `rows=N nulls=N acc=N` for `FILE COLUMN REPEATS`. None of them uses more than one thread.

## How an installation works

- `versions.sh` pins each peer: versions, source URLs, and the SHA-256 of each download. Fedora packages are checked against the system's signing keys instead.
- `recipes.sh` holds one recipe per peer: its version, the peers it needs, the programs it publishes, how it builds, and its smoke check. A recipe builds only inside its installation and a work directory under `/var/tmp`, never in `peers/`.
- `common.sh` holds the shared parts: work directories, downloads, receipts, links.
- `install.sh` builds each peer into `.local/installs/PEER/VERSION-IDENTITY/`. The identity covers the pins, the recipe, the adapter sources in `peers/`, the compiler, and the identities of the peers it needs, so a change to any of them builds a new installation and an unchanged one is reused.
- A build writes `receipt.tsv`, then runs the smoke check: every scanner must reproduce the hand-worked reductions of `peers/smoke.py`, and the dump must read a fixture exactly. Only then are the programs linked into `tools/bin`.
- Downloads are kept in `.local/sources/` and checked on every use. Nothing is installed system-wide.
- Installations are never deleted. A superseded one stays where it is, a failed one is renamed `*.failed-TIME`, and `status` counts both.

`validation/run.sh tools` runs `check all` and `validation/checks/tools_test.sh`, which exercises the installer itself against a throwaway root.

## Requirements

Bash, GNU coreutils, curl, tar, git, and, per peer: Python 3 (`python`), Cargo and Rust (`parquet-rs`), g++ (`arrow-cpp`), Zig 0.16 and g++ (`arrow-cpp-zig`, `zig-parquet`), gcc, pkg-config, dnf, rpmkeys, rpm2cpio, and cpio (`parquet-glib`), and CMake, make, dnf, and the system libdw and libelf (`kcov`).

## Layout

```text
tools/
  install.sh, common.sh, recipes.sh, versions.sh
  peers/
    smoke.py          scanner checks with hand-worked reductions
    py/               the PyArrow and DuckDB scanners
    parquet-rs/       the parquet-rs scanner and dump
    arrow-cpp/        the Arrow C++ scanners and rewrite
    arrow-cpp-zig/    the Zig scanner over libparquet
    parquet-glib/     the parquet-glib scanner
    zig-parquet/      the zig-parquet scanner
  bin/                published links (ignored)
  .local/             sources, installations, receipts (ignored)
```
