# Comparison tools

Installs the pinned peers that [validation](../validation/README.md) and the [benchmarks](../bench/README.md) compare zparq with. Using zparq needs none of them.

```bash
bash tools/install.sh status                 # pinned version and state of each peer
bash tools/install.sh build all --jobs 4     # build what is missing or changed
bash tools/install.sh check all              # receipts, links, and smoke checks, offline
```

## Peers

- `python`: PyArrow, DuckDB, Polars, and DataFusion in a virtual environment on CPython 3.14; `tools/bin/peer-python` runs it. The reference readers, the writers of the test and benchmark inputs, the Python stream adapters of the real-data peers (`peers/py/*_stream.py`), and the writers that the benchmarks time (`peers/py/table_write.py`). Every wheel is pinned by its SHA-256 in `python-requirements.txt`.
- `parquet-rs`: `parquet-rs-scan`, `parquet-rs-dump`, `parquet-rs-stream`, and `parquet-rs-table`, built from `peers/parquet-rs` with its `Cargo.lock`. The dump is validation's second, independent value oracle; the stream adapter reads columns as record batches, and the table program writes a table from memory.
- `arrow-cpp`: `arrow-cpp-scan`, `arrow-cpp-batches`, `arrow-cpp-rewrite`, and `arrow-cpp-stream`, built against the libparquet of the PyArrow wheel.
- `clickhouse`: `clickhouse-local`, the release binary of a pinned ClickHouse LTS line, checked against its SHA-256 pin.
- `parquet-glib`: `parquet-glib-scan`, against Arrow 23's C API from Fedora packages, extracted, not installed.
- `zig-parquet`: `zig-parquet-stream`, which reads columns as record batches with its C codecs.
- `parquet-testing`: the Apache Parquet test files, validation's conformance corpus.
- `kcov`: line coverage of the unit tests, built against the system's libdw.
- `real-data`: the real-world corpus, not programs. `peers/real-data/corpus.tsv` lists every file with its source, SHA-256, tier, use case, writer, codec, and row and field counts. Downloads (NYC TLC trips, ClickBench `hits` partitions, a text dataset with a revision-pinned URL) are fetched and checked against their pins. Generated files are written deterministically by `peers/real-data/corpus.py` with the pinned PyArrow and DuckDB (nested events, time series, a codec and page matrix, column counts, TPC-H lineitem and orders at scale factors 0.1 and 1, lineitem at 10, and a 100-million-row stream), and each is checked against its pin; `hits_1x6.parquet` is `hits_1` written six times by `make_long.py`. The files are linked from `.local/installs/real-data/current/`; `shape.py` checks each file's rows and fields. Validation's `real` mode and the benchmarks read them from there.

Every scanner prints `rows=N nulls=N acc=N` for `FILE COLUMN REPEATS`. None of them uses more than one thread.

The stream adapters read every column (or `--columns A,B`) as Arrow batches of 65,536 rows, and read every byte of a batch's rows once. A batch can be a slice of a larger array or share its strings with the batch before, and what belongs to other rows is not read. Those of the readers that can seek take `--rows A:B,C:D` as well, ranges of rows counted over the whole file. They print `pass rows=N batches=N`, and the Python ones the bytes they read; with `--digest` they also print one `FIELD` line per column, the digests that validation's real-data check defines, so their output can be compared with `zparq-stream`'s. `--default-threads` keeps the tool's own thread count; without it each runs on one thread. `stream_smoke.py` checks each adapter against PyArrow's digests on a fixture of two row groups.

## How an installation works

- `versions.sh` pins each peer: versions, source URLs, and the SHA-256 of each download. `python-requirements.txt` holds the PyPI wheels with their SHA-256 digests; pip installs them with `--require-hashes`. Fedora packages are pinned by `name-version-release.arch` and checked against the system's signing keys instead.
- `recipes.sh` holds one recipe per peer: its version, the peers it needs, the programs it publishes, how it builds, and its smoke check. A recipe builds only inside its installation and a work directory under `/var/tmp`, never in `peers/`. Zig and Cargo keep their package caches in their own default places (`~/.cache/zig`, `~/.cargo`), outside `.local/`. The zig-parquet build fetches five packages into the Zig cache (lz4, brotli, snappy, zstd, zlib), so it needs the network or a warm cache.
- `common.sh` holds the shared parts: work directories, downloads, receipts, links.
- `install.sh` builds each peer into `.local/installs/PEER/VERSION-IDENTITY/`. The identity covers the pins, the recipe, the adapter sources in `peers/`, the shared helpers that the recipe calls (directly or through another helper), the compiler, and the identities of the peers it builds from, so a change to any of them builds a new installation and an unchanged one is reused. A helper that only one recipe calls rebuilds only that recipe's peer.

The adapter sources are identified by their SHA-256 digests. The alternatives miss real edits: file modification time and size do not survive a checkout, and git identity does not see uncommitted changes, which is the usual state while a scanner is being edited. A skipped rebuild would time the wrong scanner, and the digest of a few kilobytes costs far less than the process starts of a `status` run. The checks in `peers/smoke.py` and `peers/stream_smoke.py` are not part of the identity: `check` runs them on every call, from the current sources. The recipe functions, their smoke functions included, are. `parquet-rs`, `parquet-glib`, and `zig-parquet` need Python only for their smoke check. `build` installs Python first to run it, but a Python pin change does not rebuild them.
- A build writes `receipt.tsv`, then runs the smoke check: every scanner must reproduce the hand-worked reductions of `peers/smoke.py` (including the batches record mode and the Python scanners), the dump must read a fixture exactly, and the `arrow-cpp-rewrite` output must read back to the same table with PyArrow. Only then are the programs linked into `tools/bin`.
- Downloads are kept in `.local/sources/` and checked on every use. Nothing is installed system-wide.
- A build of a peer whose identity, receipt, and links are unchanged reuses it without running the smoke check again; `check` runs the smoke check of every installed peer, so a damaged installation shows there.
- Installations are never deleted. A superseded one stays where it is, a failed one is renamed `*.failed-TIME`, and `status` counts both. A prefix left by a killed build (no receipt) is renamed `*.interrupted-TIME` before the peer is built again.
- One install runs at a time. `build` and `check` stop at once with a message when another install holds `.local/install.lock`; `status` never waits for the lock.

`validation/run.sh tools` runs `check all` and `validation/checks/tools_test.sh`, which exercises the installer itself against a throwaway root.

## Requirements

Bash, GNU coreutils, util-linux (`flock`), curl, and tar for every peer. Per peer: CPython 3.14 as `python3.14` (`python`, `real-data`), Cargo and Rust (`parquet-rs`), g++ (`arrow-cpp`), gcc, pkg-config, dnf, rpmkeys, rpm2cpio, and cpio (`parquet-glib`), Zig 0.17.1 as `zig` or `zig017` (`zig-parquet`), and CMake, make, g++, gcc, dnf, rpmkeys, rpm2cpio, and cpio, with the system libdw and libelf from `elfutils-libs` (`kcov`).

## Layout

```text
tools/
  install.sh, common.sh, recipes.sh, versions.sh
  peers/
    smoke.py          scanner checks with hand-worked reductions
    stream_smoke.py   stream adapter checks against PyArrow's digests
    py/               the PyArrow and DuckDB scanners, the Python stream adapters, and their shared digest module
    parquet-rs/       the parquet-rs scanner, dump, and stream adapter
    arrow-cpp/        the Arrow C++ scanners, rewrite, and stream adapter, with its SHA-256
    parquet-glib/     the parquet-glib scanner
    zig-parquet/      the zig-parquet scanner
    real-data/        the corpus table, the writer of the generated files, the derived file's writer, and the shape check
  bin/                published links (ignored)
  .local/             sources, installations, receipts (ignored)
```
