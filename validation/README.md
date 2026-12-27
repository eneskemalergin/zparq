# Validation

Long checks that go beyond the unit tests: whole files compared with other readers and writers, damaged files, failing allocations, large real files, and the package as a dependency. You do not need them for a normal change; `zig build test` covers those. They are for bigger changes and for releases.

```bash
bash tools/install.sh build check-python parquet-rs clickhouse parquet-testing real-data kcov
bash validation/run.sh                      # the usual stages, 4 to 6 minutes
bash validation/run.sh read paths           # only stages whose names start with these words
bash validation/run.sh release              # with coverage and larger files, 6 to 8 minutes
bash validation/run.sh -- extra.parquet     # with files of your own
bash validation/run.sh --help               # all options
```

## Requirements

- Linux with systemd (`systemd-run --user`), util-linux (`prlimit`), GNU coreutils and binutils, and Python 3.
- The other readers and the test files, which `tools/install.sh` puts into the checkout. They take about 8 GB. [`tools/README.md`](../tools/README.md) lists what the installer needs. It is made for Fedora.

A stage whose reader or data is not installed is reported as `unavailable`, and the others still run.

## Which check to run

- **While you edit:** the related unit tests, `zig build test -Dtest-filter=TEXT`, and the stages for what you change.
- **Before a merge:** `bash validation/run.sh release`. A stage that passed runs again only if something it depends on has changed.
- **With another compiler:** set `ZPARQ_ZIG`, for example `ZPARQ_ZIG=zig017 bash validation/run.sh release`.
- **For ARM64:** `bash tools/install.sh build arm64`, then `bash validation/run.sh arm64`. It uses an emulator, takes about three minutes, and runs only if you name it.
- **After a change in `tools/`:** `bash validation/run.sh peers`, which compares the other readers with zparq.

Speed is measured elsewhere, by [`bench/compare.py`](../bench/README.md#compare-two-versions).

## Files

- **Fixtures:** `tests/data/`, and the files given after `--`.
- **Shapes:** about 130 small files by PyArrow, DuckDB, Polars, and ClickHouse (`checks/write_shapes.py`), with every type, nesting, codec, encoding, and page version that each of them can write, and with special cases such as empty tables. They are written once, to `zig-out/shapes/`.
- **Corpus:** the pinned Apache parquet-testing files.
- **Random files:** random tables that PyArrow, DuckDB, Polars, and parquet-rs write with random options (`checks/random_files.py`). The seed changes with the library.
- **Real files:** taxi trips, web logs, texts, orders, events, and time series, in three tiers (`tools/peers/real-data/corpus.tsv`).

## Stages that read

- **`read-fixtures`, `read-shapes`, `read-corpus`:** zparq reads each column whole, and parquet-rs and PyArrow must read the same values, nulls, and levels (`checks/read_check.py`). A shape or a file of the corpus must keep the outcome that `shapes/expected.tsv` or `conformance/expected.tsv` records.
- **`paths`:** all other ways to read a file return the same values or fail in the same way: from memory or from a file, in the dense layout, with cursors, and in batches of any size (`validate paths`).
- **`arrow`, `arrow-shapes`, `arrow-corpus`:** zparq's Arrow streams have the values that PyArrow reads, for every layout of strings. The same is checked for IPC streams and files, both written and read. DuckDB and Polars also read the streams of the fixtures (`checks/arrow_check.py`).
- **`filter`:** a filtered read contains every row that matches according to PyArrow (`checks/filter_check.py`).
- **`foreign`:** 800 random files go through all of the above. If PyArrow and parquet-rs cannot read a file, the values are compared with the table it was written from.

## Stages that write

- **`random`:** 4,000 random tables are written with random options by every writer of zparq and read back in every way. Values, types, statistics, and page indexes must match the source (`validate random`).
- **`write-random`:** 500 such tables, read by PyArrow, DuckDB, and parquet-rs. `checks/audit.py` compares all metadata of each file with its rows and options.
- **`write-tables`:** the fixtures, the shapes, and small real files are rewritten by zparq and read by the same three.
- **`write-layout`:** a table with metadata, a sort order, and settings for single columns is written with five page sizes. DataFusion uses its page index to find rows.

## Stages for damage and memory

- **`fuzz`:** `validate fuzz` reads some fifty thousand damaged files in ten seconds. A read must not crash, leak, use more than 512 MiB, take longer than five seconds, or return an Arrow array that points outside its buffers. If a damaged file can still be read but gives other values, parquet-rs and PyArrow read it too (`checks/fuzz_check.py`). `mutate/rules.tsv` lists the known reasons for differences.
- **`corrupt`:** the fixtures and the corpus are read with single bytes flipped, at positions that depend on the seed. No read may leak or crash.
- **`leaks`:** the same files are read while one allocation fails, once for every call stack that allocates.
- **`leak-control`:** an intentional leak must be detected.
- **`allocators`:** reading and writing work the same with other allocators than the one of libc.

## Stages for real files

- **`real-streams`:** the values are compared with PyArrow, with strings as plain values, dictionaries, and views.
- **`real-filter`:** filters on the same files, as in `filter`.
- **`real-work`:** the number of instructions and the peak memory of 53 reads and writes must not exceed the values in `real/work.tsv` (`checks/work.py`). The peak of each read must also stay below the bound that the wiki gives. The recorded values are for one compiler and one processor, and the stage compares nothing on others. If a change is meant to need more instructions, record them again with `work.py --record`.
- **`peers`:** seven other readers read the files, and the digests of all columns are compared (`real/peers.tsv`).

## Other stages

- **`unit-budget`:** the unit tests in Debug, each under 250 ms of processor time.
- **`unit-fast`, `unit-baseline`, `unit-seeds`:** the unit tests in release mode, for a processor without AVX2, and with 30 more seeds.
- **`arm64-unit`, `arm64-unit-fast`:** the unit tests as ARM64 programs in both modes, run under the emulator QEMU with the libraries of `tools/`.
- **`arm64-values`:** on ARM64, zparq must read the same values and write the same bytes as on x86-64. Only uncompressed and Snappy files are compared byte for byte, because the versions of the compression libraries can differ.
- **`selftest`:** the checks themselves are tested with known errors (`checks/checks_test.py`), and unsupported struct types must give the right compile errors (`unit/refused.zig`).
- **`format`, `bench-report`:** the sources are formatted, and the benchmark tables in the documents match the stored results.
- **`consumer`:** a small project depends on the package, which must have exactly the files that `build.zig.zon` lists.
- **`coverage`:** the line coverage of `src/` by the unit tests, measured with kcov.
- **`tools-check`, `tools-test`:** the installed readers, and the installer itself.

## A run

By default, two stages run at the same time, each with one core and half of 4 GiB of memory (`--jobs`, `--memory`). The results are in a new folder in `tmp/validation/`: `stages.tsv`, a log for each stage, and the files of failed stages. The programs are built in ReleaseSafe mode, so that undefined behavior is detected. Only `real-work` and `peers` use ReleaseFast.

A stage is skipped if it has passed before with the same inputs, which `checks/stage_key.py` hashes. It is then shown with the date of that run.

## Layout

`validation/build.zig` repeats some of the root `build.zig`, because it uses its own test runner. If you change the test files or the linked libraries, change both.

```text
run.sh            the stages
program.zig       one program for all commands: zparq-dump, zparq-stream, zparq-record-write,
                  zparq-table, and validate
validate.zig      whole files: paths, filter, leaks, corrupt, allocators
fuzz.zig          damaged files
random.zig        random tables, with random/
adapters/         the commands that print or write a file
arrow_bridge.zig  a C library that the Python checks load
checks/           the Python checks
conformance/, shapes/, mutate/, real/
                  recorded outcomes, rules, and counts
consumer/         a project that depends on zparq
unit/             the timing test runner
```
