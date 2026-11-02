# Benchmarks

Times zarrow against other Parquet readers on selected columns, after checking that every compared reader produces the same reduction. A result is cached by its data, reader, measurement settings, and host, so a run measures only what changed. Timing uses zebrac; correctness beyond one reduction per case belongs to [validation](../validation/README.md).

## Setup

The compared readers are installed and checked by [tools](../tools/README.md); the benchmark builds only zarrow's own scanner, `bench/scan`.

```bash
bash tools/install.sh build python parquet-rs arrow-cpp arrow-cpp-zig parquet-glib zig-parquet
tools/bin/peer-python bench/generate.py      # writes data/bench/pyarrow/v1/
python3 bench/bench.py status
```

## Commands

```bash
python3 bench/bench.py status                      # readers, build state, versions, cases, exclusions
python3 bench/bench.py run --dry-run               # what a run would build, reuse, and time
python3 bench/bench.py run                         # check, then time what changed
python3 bench/bench.py run --check-only            # reductions only, no timing
python3 bench/bench.py run --case dict-benches_1048576-string --tool zarrow --tool parquet-rs
python3 bench/bench.py run --force-tool zarrow     # retime one reader
python3 bench/bench.py run --manifest bench/manifests/physical-compare.json
python3 bench/bench.py history --limit 10
python3 bench/bench.py gc --keep-runs 20 --yes     # drop older reports
python3 bench/bench.py clean --yes                 # drop the caches, keep reports
python3 bench/bench_test.py                        # the harness's own tests
```

Without a manifest, the harness reads every `benches_*.parquet` under `data/bench` with the columns `int64`, `float64`, `string`, and `bool`. [Manifests](manifests/README.md) select cases, tiers, and output groups.

## Readers

- `zarrow`: dense values, preloaded input, reader reopened per scan.
- `zarrow-reuse`: dense values, positional file input, reader and batch reused.
- `zarrow-spaced`: spaced leaf values, positional file input, reader and batch reused.
- `zarrow-spaced-buffer`: spaced leaf values, preloaded input, reader and batch reused.
- `zarrow-stream`: spaced page views from the column cursor, buffers reused across groups and scans.
- `zarrow-arrow`: independently owned primitive Arrow arrays; strings export as binary.
- `arrow-cpp-batches`: owned Arrow batches from Arrow C++, 65,536-row requests, page checksums on.
- `arrow-cpp` and `arrow-cpp-zig`: dense values and definition levels from the libparquet column reader, from C++ and from Zig.
- `parquet-rs`: Arrow record batches from parquet-rs.
- `zig-parquet` and `zig-parquet-c`: Arrow arrays from zig-parquet with its Zig or its C codecs.
- `parquet-glib` and `pyarrow`: Arrow tables through their bindings.
- `duckdb`: an SQL aggregate, Python startup included.

Each reader reports an output group (`dense_batch`, `spaced_leaf`, `dense_leaf_levels`, `arrow_array`, `arrow_table`, `sql`). Compare within a group: a dense aggregate is not the same work as producing Arrow arrays. The `physical_column` manifest filter selects the spaced and the dense-with-levels groups together; it names an API family, not equal work.

Times are whole-process wall time: startup, loading, metadata, decoding, and the reduction.

## Fairness

- Compiled readers are release builds: Zig ReleaseFast, Cargo `--release`, `-O3` for C and C++. They are single-threaded; DuckDB sets `threads=1` and PyArrow `use_threads=False`.
- Measured processes get a fixed environment: inherited `PYTHONPATH`, `PYTHONHOME`, `LD_PRELOAD`, and compiler flags are dropped, and thread-count variables are set to 1.
- Input modes differ. DuckDB and the zarrow file variants read positionally; the others preload the file, and their RSS includes it.
- Every report records the host, kernel, governor, load, CPU, memory, compiler, and reader versions. The harness installs nothing, pins no CPU, and drops no cache.
- A lock prevents overlapping runs; commands have timeouts and are killed with their process group.

## Caches and reports

Everything the harness writes is under `tmp/bench/`:

- **Builds** of `bench/scan` are reused while its sources, the compiler, and the build environment are unchanged. A peer's identity is its installation receipt, so reinstalling it invalidates its results.
- **Results** are reused while the case, reader, measurement settings, environment, and host match.
- **Checks** are stored by case, reader, expected value, checker version, and host, independent of timing settings.
- **References** (the expected reduction of a case) are stored by case, checker version, and PyArrow version.
- **Reports**: each run writes `tmp/bench/reports/RUN/` (`report.md`, `report.json`, `environment.json`, `cases.json`, `raw/CASE.json`) and appends a line to `history.jsonl`.

A failed check is never cached. `--no-cache` bypasses results, checks, and references for one run; `--rebuild` rebuilds `bench/scan`; `--ignore-host` reuses results across hosts on purpose.

## Records, rewriting, and ingestion

`bench/scan --source file --reader records FILE FIELDS REPEATS` reads comma-separated top-level fields into one owned Arrow record per row group through `readRowGroupColumns`; `tools/bin/arrow-cpp-batches --records` does the same with Arrow C++. `rows` counts records, `nulls` counts null cells across the fields, and `acc` combines their reductions modulo 2^64. Check such readers with `tools/peers/smoke.py --record-scanner NAME COMMAND --fixture-dir NEW_DIRECTORY`.

The rewrite and ingestion comparisons pair zarrow's validation adapters (`zarrow-rewrite`, `zarrow-ingest`, built by `validation/build.zig`) with `tools/bin/arrow-cpp-rewrite`. Writing to `--discard` measures read, encode, and finalize into a counting sink, not storage. Check their outputs with `validation/checks/check_ingestion.py` before timing them.

## Layout

```text
bench/
  bench.py, bench_test.py   entry point and harness tests
  generate.py               writes the Kikkon column-scan inputs to data/bench
  harness/                  catalog, cases, caches, runner, reports, command line
  manifests/                case selections
  scan/                     zarrow's scanner
```
