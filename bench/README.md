# Benchmarks

Times zparq against other Parquet readers on selected columns, after checking that every compared reader produces the same reduction. A result is cached by its data, reader, measurement settings, and host, so a run measures only what changed. Timing uses zebrac; correctness beyond one reduction per case belongs to [validation](../validation/README.md).

## Setup

The compared readers are installed and checked by [tools](../tools/README.md); the benchmark builds only zparq's own scanner, `bench/scan`.

```bash
bash tools/install.sh build python parquet-rs arrow-cpp parquet-glib zig-parquet real-data
python3 bench/bench.py status
```

`status` and `run` write the column-scan inputs under `data/bench/pyarrow/v1/` with the pinned PyArrow when no `benches_*.parquet` exists there. To write them by hand, run `tools/bin/peer-python bench/generate.py`. Rewriting identical bytes leaves the files and their caches alone.

The large-page dictionary input is not written by default. `tools/bin/peer-python bench/generate.py --dictionary` writes `data/bench/dictionary/v1/dict_pages_1048576.parquet`, which the dictionary manifest reads. The real-data manifest reads the files that `real-data` installs, so it needs no generation.

## Commands

```bash
python3 bench/bench.py status                      # readers, build state, versions, cases, exclusions
python3 bench/bench.py run --build-only            # build bench/scan and report each tool's state
python3 bench/bench.py run --dry-run               # what a run would build, reuse, and time
python3 bench/bench.py run                         # check, then time what changed
python3 bench/bench.py run --check-only            # reductions only, no timing
python3 bench/bench.py run --case dict-benches_1048576-string --tool zparq --tool parquet-rs
python3 bench/bench.py run --force-tool zparq     # retime one reader
python3 bench/bench.py run --manifest bench/manifests/physical-compare.json
python3 bench/bench.py run --manifest bench/manifests/real-data.json --tier zstd
python3 bench/bench.py run --manifest bench/manifests/real-data.json --tier wide --tier bytes
python3 bench/bench.py run --manifest bench/manifests/dictionary.json
python3 bench/bench.py history --limit 10
python3 bench/bench.py gc --keep-runs 20 --yes     # drop older reports and stale cache entries
python3 bench/bench.py clean --yes                 # drop the caches, keep reports
python3 bench/bench_test.py                        # the harness's own tests; validation/run.sh dev runs them too
```

Without a manifest, the harness reads every `benches_*.parquet` under `data/bench` with the columns `int64`, `float64`, `string`, and `bool`. [Manifests](manifests/README.md) select cases, tiers, and output groups.

Settings come from the environment for `run`, and from the options of the same name. `status` uses the fixed defaults.

| Variable         | Option             | Default | Sets                                            |
| ---------------- | ------------------ | ------- | ----------------------------------------------- |
| `REPEATS`        | `--repeats`        | 3       | scans per timed sample                          |
| `WARMUP`         | `--warmup`         | 1       | unmeasured zebrac rounds                        |
| `MIN_SAMPLES`    | `--min-samples`    | 5       | fewest measured samples                         |
| `MAX_SAMPLES`    | `--max-samples`    | 8       | most measured samples                           |
| `DURATION`       | `--duration`       | 2000    | sampling time, ms                               |
| `TIMEOUT`        | `--timeout`        | 900     | one timed batch, s                              |
| `CHECK_TIMEOUT`  | `--check-timeout`  | 180     | one check run, s                                |
| `HELPER_TIMEOUT` | `--helper-timeout` | 120     | the reference helper and the input generator, s |
| `BUILD_TIMEOUT`  | `--build-timeout`  | 1800    | one build, s                                    |

## Compare two versions

`compare.py` answers whether a change made zparq faster or smaller, in about a minute:

```bash
python3 bench/compare.py                 # the working tree against main
python3 bench/compare.py v0.2.0          # against any revision
python3 bench/compare.py HEAD~1 --seconds 20 --reads hits_1 --writes --snappy
```

It builds both versions, runs them in turns on eight files read, four written with the writer's defaults, and five written with Snappy and a dictionary on every column, and prints for each the times, their ratio, the ratio of the instructions, and the peak memory. Instructions do not vary with the load of the machine, so they settle a difference of a few percent that the times leave open. It times no other reader; `run` does.

## Readers

- `zparq`: dense values, preloaded input, reader reopened per scan.
- `zparq-reuse`: dense values, positional file input, reader and batch reused.
- `zparq-spaced`: spaced leaf values, positional file input, reader and batch reused.
- `zparq-spaced-buffer`: spaced leaf values, preloaded input, reader and batch reused.
- `zparq-stream`: spaced page views from the column cursor, buffers reused across groups and scans.
- `zparq-arrow`: independently owned primitive Arrow arrays; strings export as binary.
- `arrow-cpp-batches`: owned Arrow batches from Arrow C++, 65,536-row requests, page checksums on.
- `zparq-records` and `arrow-cpp-batches-records`: the top-level fields of a record case, as one owned Arrow record batch per row group. Only record cases select them.
- `zparq-fields`: the same fields as one record stream per file. One `RecordBatchReader` covers all selected fields, and every batch of its Arrow export is read. Compare it with the two record readers above.
- `arrow-cpp`: dense values and definition levels from the libparquet column reader, from C++.
- `parquet-rs`: Arrow record batches from parquet-rs.
- `zig-parquet` and `zig-parquet-c`: Arrow arrays from zig-parquet with its Zig or its C codecs.
- `parquet-glib` and `pyarrow`: Arrow tables through their bindings.
- `duckdb`: an SQL aggregate, Python startup included.

Each reader reports an output group (`dense_batch`, `spaced_leaf`, `dense_leaf_levels`, `arrow_array`, `arrow_table`, `record_batch`, `sql`). Compare within a group: a dense aggregate is not the same work as producing Arrow arrays. The `physical_column` manifest filter selects the spaced and the dense-with-levels groups together; it names an API family, not equal work.

Each reduction is a sum modulo 2^64 of per-value terms: the integer values, the UTF-8 bytes of the strings, the true booleans, and the IEEE-754 bit patterns of the floats. Integer addition is exact in any order, so every reader's result is comparable and no reader needs a particular summation order.

- `sum_i64_mod64`: the integer values.
- `sum_f64_bit_patterns`: the bit patterns of the floats.
- `utf8_bytes`: the byte length of each binary or string value.
- `true_count`: the true booleans.
- `bytes_sum_mod64`: every byte of each binary or string value. It reads the value bytes, where `utf8_bytes` only reads the lengths. A reader takes it through `--reduction bytes_sum_mod64`. DuckDB has no SQL aggregate over a value's bytes, so it is excluded from cases that select it.
- `record_fields`: a record case's fields, each reduced by its type. Integers of every width sum their values, binary and string fields sum their lengths, floats add their bit patterns, and the nulls of all fields add up.

A reader takes the reduction of a column from its physical and Arrow types, so any column name works. The exception is DuckDB, whose SQL names the four standard columns.

Four startup baselines run in every case's batch: `startup-native` (a program that returns at once), `startup-zparq` (the same program behind the launcher that sets zparq's environment), `startup-pyarrow` (interpreter start and the PyArrow imports of its reader), and `startup-duckdb`. They are output group `startup`. The report lists them apart, does not rank them, and does not check them.

Each row shows two figures derived from the baselines, after the mean, median, minimum, and coefficient of variation:

- `per scan ms`: the row's mean minus the `startup-native` mean of the same batch (`startup-zparq` for a zparq row), divided by the repeat count. It is the cost of one scan with the process start removed. For a Python row it still holds the interpreter start, because the native baseline is the one subtracted; the `startup %` column shows the share of its own runtime's baseline.
- `startup %`: the row's own baseline over the row's mean. For zparq that is `startup-zparq`, for another native reader `startup-native`, and for PyArrow and DuckDB their interpreter baseline.

Both figures compare fresh rows of one batch only, so a cached row shows `-`.

Times are whole-process wall time: startup, loading, metadata, decoding, and the reduction. One timed sample runs the scan `REPEATS` times in one process. Reuse variants amortize their setup across those scans; reopen variants do not, so the repeat count changes what a comparison measures.

Each row shows the mean, the median, the minimum, and the coefficient of variation (standard deviation over mean) of zebrac's samples. zebrac keeps no per-sample list, so the report has no percentiles.

## Fairness

- Compiled readers are release builds: Zig ReleaseFast, Cargo `--release`, `-O3` for C and C++. They are single-threaded. DuckDB sets `threads=1`. PyArrow runs with one CPU thread and one I/O thread (`pyarrow.set_cpu_count(1)` and `pyarrow.set_io_thread_count(1)`) and reads with `use_threads=False`.
- Measured processes get a fixed environment: `PATH` is `/usr/local/bin:/usr/bin:/bin`, and the locale and the OpenMP, OpenBLAS, and MKL thread counts are set to 1. No other variable is passed on, so the shell's `PATH`, `HOME`, `TMPDIR`, user names, `PYTHONPATH`, `LD_PRELOAD`, and compiler flags do not change a result or its identity. The build keeps the caller's `PATH`, because `zig` may live outside the fixed one.
- `ZPARQ_ZIG` names the Zig command that builds `bench/scan` (default `zig`). The build uses the fast release mode in that compiler's spelling: `fast` in Zig 0.17, `ReleaseFast` in Zig 0.16.
- zparq's readers run through `/usr/bin/env GLIBC_TUNABLES=glibc.malloc.hugetlb=1:glibc.malloc.mmap_threshold=33554432`, because their large page bodies are fresh allocations: huge pages fault them in more cheaply, and a 32 MiB mmap threshold keeps freed bodies below it in the heap for reuse. zebrac gives a whole batch one environment, so the setting reaches zparq's rows only, and the peers keep theirs. The launcher adds one exec to each zparq process; the `startup-zparq` baseline runs the same launcher, and zparq's rows subtract it per scan.
- Input modes differ. DuckDB, `arrow-cpp-batches`, and the zparq file variants open the path and read it positionally. The other tools read the whole file into memory first, and their RSS includes it.
- Every report records the host, kernel, governor, CPU, memory, compiler, and reader versions. The load is read before and after each timed batch, and both values are printed. The harness installs nothing, pins no CPU, and drops no cache.
- A tool that fails during timing fails only its own row. Its samples are marked failed, and the other tools in the batch still complete.
- A lock on the cache prevents overlapping bench runs; commands have timeouts and are killed with their process group.
- Each timed batch holds the machine-wide timing lock `/var/tmp/zparq-real-time.lock` (`--timing-lock`), the lock validation's timing stages hold, so timed runs from any checkout on the machine queue instead of overlapping. A batch waits at most 20 minutes for it; a lock that stays busy fails the run and names the lock. The wait is not part of the batch's timeout or its load readings.

## Caches and reports

Everything the harness writes is under `tmp/bench/`:

- **Builds** of `bench/scan` are reused while its sources, the compiler, and the build environment are unchanged. A peer's identity is its installation receipt, so reinstalling it invalidates its results.
- **Inputs** are identified by their size and the CRC32 of their Parquet footer, not by mtime. The footer holds the schema, the offsets and sizes of every page, and the statistics. It does not cover page bytes: a data-only change that keeps the footer is not seen, so use `--no-cache` after such a change.
- **Results** are reused while the case, reader, measurement settings, environment, and host match. Each reused result is checked against the current reference before it is reported.
- **Checks** are stored by case, reader, expected value, checker version, host, and timing repeat count. The check runs the timed command with the same repeat count.
- **References** (the expected reduction of a case) are stored by case, checker version, PyArrow version, and the text of the reduction script.
- **Reports**: each run writes `tmp/bench/reports/RUN/` (`report.md`, `report.json`, `raw/CASE.json`, the zebrac output of each case) and appends a line to `history.jsonl`. `report.json` holds every field of the run, including the host, tools, and cases.

A failed check is never cached. `--no-cache` bypasses results, checks, and references for one run; `--force` ignores result entries only; `--rebuild` rebuilds `bench/scan`; `--ignore-host` reuses results across hosts on purpose. `gc --yes` also deletes cache entries written by another schema or checker version, and builds that no current tool produces.

Ratios appear only between rows timed in the same zebrac batch. A row from an earlier run has no ratio in the "vs group" column; its change is shown in "vs earlier run".

## Records

`bench/scan --source file --reader records FILE FIELDS REPEATS` reads comma-separated top-level fields into one owned Arrow record per row group through `readRowGroupFields`; `tools/bin/arrow-cpp-batches --records` does the same with Arrow C++. `rows` counts records, `nulls` counts null cells across the fields, and `acc` combines their reductions modulo 2^64. Check such readers with `tools/peers/smoke.py --record-scanner NAME COMMAND --fixture-dir NEW_DIRECTORY`.

`bench/scan --source file --reader fields FILE FIELDS REPEATS` is the stream form. One `RecordBatchReader` covers the selected fields, and `arrow.exportRecordStream` exports it once per file. Every exported batch is read and reduced in the same way. The field stream takes a 1 GiB decode budget: the default 64 MiB refuses the 105 leaves of the ClickBench `hits` file, because every leaf holds its decoded page.

The record reductions follow the field types, not the names: `int16`, `uint16`, `int32`, and `int64` sum their values, binary and string fields sum their lengths, floats add their bit patterns, and booleans count the true values.

The record comparison is timed by [manifests/records.json](manifests/records.json). A record case names its fields in its column, separated by commas. Its reference (`record_fields`) reduces each field as its scalar case does, adds the nulls of all fields, and adds the bit patterns of the float fields into the same sum modulo 2^64, as the scanners do. The reference reads one field at a time, so a wide file needs one column of memory at once.

## Real-world and large-page inputs

- [manifests/real-data.json](manifests/real-data.json) reads three public files that `tools/install.sh build real-data` installs under `tools/.local/installs/real-data/current/`. The NYC TLC yellow taxi file (January 2024, ZSTD, three row groups) has a double and an int64 column for the `zstd` tier. The ClickBench `hits_1` file (1,000,000 rows, 105 columns, SNAPPY) has its 105 fields as record cases in the `wide` tier, and its `Title` binary column in the `bytes` tier, where the bytes reduction and the length reduction read the same values. The six-times rewrite `hits_1x6` (6,000,000 rows, 18 row groups, 20,000-row pages) is the long wide case, also in `wide`.
- [manifests/dictionary.json](manifests/dictionary.json) reads `data/bench/dictionary/v1/dict_pages_1048576.parquet`, written by `bench/generate.py --dictionary`. It has 1,048,576 rows: a string column of about 2^18 distinct values with nulls, and an int64 column of 2^20 distinct values. Each column chunk is one dictionary page and one data page, so single pages carry hundreds of thousands of values.

The real-data cases are timed with their tiers, for example `--manifest bench/manifests/real-data.json --tier wide`. The wide and long cases read 105 columns, so their timed runs take longer than the scalar cases; a sample count below the default keeps them short (`--min-samples 3 --max-samples 3`).

## Layout

```text
bench/
  bench.py, bench_test.py   entry point and harness tests
  generate.py               writes the Kikkon column-scan inputs (also run on demand)
  harness/                  catalog, cases, caches, runner, reports, command line
  manifests/                case selections
  scan/                     zparq's scanner
```
