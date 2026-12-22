# Validation

Checks of zparq beyond its unit tests: whole files against independent readers and writers, damaged input, failed allocations, real files, and the package as a dependency. The unit tests are in `tests/` and beside the code. Validation is a developer tool: the root `build.zig` knows nothing of it, and the package does not contain it.

```bash
bash tools/install.sh build check-python parquet-rs clickhouse parquet-testing real-data kcov arm64
bash validation/run.sh                      # every stage but arm64, coverage, tools, and peers
bash validation/run.sh read paths           # the stages whose names start with these words
bash validation/run.sh release              # with coverage and tools, and more of the real files
bash validation/run.sh -- extra.parquet     # with more files beside the fixtures
```

## Which check to run

- **During an edit:** the unit tests that it touches, `zig build test -Dtest-filter=TEXT`, and the stages that read or write what changed.
- **When a change is complete:** `bash validation/run.sh release`. A stage is not run again while nothing that it reads has changed, so the run costs what the change touches.
- **For ARM64:** `bash validation/run.sh arm64`, about three minutes under an emulator. It runs only when it is named.
- **For another compiler:** `ZPARQ_ZIG=zig017 bash validation/run.sh release`. `ZPARQ_ZIG` names the command that builds everything.
- **After a change to `tools/` or to the corpus:** `peers`, too. It compares other readers with zparq, so it says nothing new about a change to zparq.

Speed is not checked here but in [bench](../bench/README.md), where `bench/compare.py` compares two versions of zparq.

## Files

Each kind of file goes through the same few checks.

- **Fixtures:** `tests/data/`, and the files given after `--`.
- **Shapes:** about 130 small files by PyArrow, DuckDB, Polars, and ClickHouse (`checks/write_shapes.py`), with every type, nesting, codec, encoding, and page version of each writer, and with edges, such as no rows or a list longer than a page. They are written once, to `zig-out/shapes/`.
- **Corpus:** the pinned Apache parquet-testing files.
- **Random files:** random tables that PyArrow, DuckDB, Polars, and parquet-rs write under random options (`checks/random_files.py`), with other seeds for each version of the library.
- **Real files:** taxi trips, web logs, texts, orders, events, and time series, in three tiers (`tools/peers/real-data/corpus.tsv`).

## Stages that read

- **`read-fixtures`, `read-shapes`, `read-corpus`:** zparq reads each column whole, and parquet-rs and PyArrow must read the same values, nulls, and levels (`checks/read_check.py`). A shape or a file of the corpus must keep the outcome that `shapes/expected.tsv` or `conformance/expected.tsv` records.
- **`paths`:** every other way to read a file gives what the whole columns hold, or fails as they do: from memory and from the file, dense, by cursors, and as records of any size (`validate paths`).
- **`arrow`, `arrow-shapes`, `arrow-corpus`:** zparq's Arrow streams hold what PyArrow reads, in each layout of byte arrays, and so do its IPC streams and files, in both directions. DuckDB and Polars read the streams of the fixtures as well (`checks/arrow_check.py`).
- **`filter`:** a filtered read leaves out no row that PyArrow keeps, and the others are those of the file (`checks/filter_check.py`).
- **`foreign`:** 800 random files through all of the above. Where PyArrow and parquet-rs fail, the table that was written decides.

## Stages that write

- **`random`:** 4,000 random tables, written under random options with every writer, and read back on every path of zparq. Values, types, statistics, and page indexes must be those of the source (`validate random`).
- **`write-random`:** 500 such tables, read by PyArrow, DuckDB, and parquet-rs. `checks/audit.py` holds what each file states of its groups, chunks, pages, bounds, and orders against its rows and its options.
- **`write-tables`:** the records of the fixtures, the shapes, and small real files, written again and read by the same three.
- **`write-layout`:** a table with metadata, a declared order, and settings of single columns, in pages of five sizes. DataFusion finds ranges of its rows by the page index.

## Stages for damage and memory

- **`fuzz`:** `validate fuzz` reads some fifty thousand damaged files in ten seconds. A read must not crash, leak, free what it does not hold, take more than 512 MiB, last over five seconds, or hand out an Arrow array that points outside its buffers. parquet-rs and PyArrow judge some of the files that read otherwise than undamaged (`checks/fuzz_check.py`), and `mutate/rules.tsv` names the known reasons why one of them does not agree.
- **`corrupt`:** the fixtures and the corpus are read on every path with single bytes flipped. The seed moves the bytes, so that each version of the library meets others. No read may leak or crash.
- **`leaks`:** the same files are read with an allocation failing, once for every place in the code that allocates, which is a call stack.
- **`leak-control`:** a leak made on purpose must be seen.
- **`allocators`:** files read and are written the same with other allocators than that of libc.

## Stages for real files

- **`real-streams`:** the streams of the tier's files hold what PyArrow reads, with byte arrays as plain values, dictionaries, and views.
- **`real-filter`:** filters on the same files.
- **`real-work`:** the instructions and the peak memory of 51 reads and writes against `real/work.tsv` (`checks/work.py`), and each read's peak against the bound of the wiki's memory formula. The counts repeat however busy the machine is. They belong to one compiler and one processor, and on another nothing is compared. After a change that is meant to cost or save work, `work.py --record` writes the table anew.
- **`peers`:** seven other readers stream the tier's files, and the digests of every column are compared with zparq's (`real/peers.tsv`).

## Other stages

- **`unit-budget`:** the unit tests in Debug, each under 250 ms of processor time.
- **`unit-fast`, `unit-baseline`, `unit-seeds`:** the unit tests in the fast mode and for a processor without AVX2, whose vector code is other code, and the property tests with 30 more seeds.
- **`arm64-unit`, `arm64-unit-fast`:** the unit tests as ARM64 programs in both modes, run under the emulator QEMU with the libraries of `tools/`.
- **`arm64-values`:** such a program must read the same values from the fixtures and the quick real files as the one for x86-64, write the same bytes, and read back 100 random tables. Only uncompressed and Snappy files are compared, since the codec libraries of the two systems may differ in version.
- **`selftest`:** the checks must notice what they are there for (`checks/checks_test.py`), and the structs that no table can hold must be refused by the compiler, each with its message (`unit/refused.zig`).
- **`format`, `bench-report`:** the format of the sources, and the benchmark tables in the documents against the stored results.
- **`consumer`:** a project fetches the package, which holds exactly the files that `build.zig.zon` names, and builds and reads.
- **`coverage`:** the lines of `src/` that the unit tests reach, by kcov.
- **`tools-check`, `tools-test`:** the installed peers, and the installer itself.

## A run

Stages run side by side, `--jobs` at a time, each with one core and its share of `--memory`, 4 GiB by default, which is also the most that a build takes. A run leaves a folder in `tmp/validation/` with `stages.tsv` and a log for each stage, and what a failed stage wrote. The programs are built ReleaseSafe, so undefined behavior ends a program instead of passing unseen. Only `real-work` and `peers` use the fast mode. `bash validation/run.sh --help` lists the options.

A stage that passed is known by a key of everything that it reads (`checks/stage_key.py`), and shows as passed, with the date, while the key stays the same.

## Layout

`validation/build.zig` repeats the test roots and the module setup of the root `build.zig`, because the checks need a test runner and a backend that the root build does not use. A change to a test root or to a system library is made in both places.

```text
run.sh            the stages
program.zig       one program for all commands: zparq-dump, zparq-stream, zparq-record-write,
                  zparq-table, and validate
validate.zig      whole files: paths, filter, leaks, corrupt, allocators
fuzz.zig          damaged files
random.zig        random tables, with random/
adapters/         the commands that print or write a file
arrow_bridge.zig  the C library between zparq and the Python checks
checks/           the Python checks
conformance/, shapes/, mutate/, real/
                  recorded outcomes, rules, and counts
consumer/         a project that depends on zparq
unit/             the timing test runner
```
