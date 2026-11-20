# Validation

Checks of zparq beyond its unit tests: whole files, independent readers, damaged input, memory, coverage, and the package as a dependency. Unit tests live in `tests/` and beside the code; the comparison readers are installed by [tools](../tools/README.md). Validation is a developer tool: the root `build.zig` knows nothing of it and the package does not contain it.

```bash
bash tools/install.sh build python parquet-rs arrow-cpp parquet-testing kcov
bash validation/run.sh dev                   # development: quick real-world files and conformance outcomes
bash validation/run.sh                       # integration
bash validation/run.sh conformance mutate    # several modes in one run
bash validation/run.sh real                  # real-world files (needs the real-data peer)
bash validation/run.sh peers                 # the peers on the real-world files (needs them installed)
bash validation/run.sh release               # everything, with a five-minute campaign
bash validation/run.sh -- extra.parquet      # add files to the value, leak, and source checks
```

## Which check to run

- **During an edit:** the unit tests it touches, `zig build test -Dtest-filter=TEXT` (`-Dtest-suite=public|internal|all`), then `bash validation/run.sh dev`.
- **When a change is complete:** `zig build test` in Debug and ReleaseFast, then `bash validation/run.sh integration conformance real --tier quick`.
- **Reading or decoding:** add `conformance` and `mutate`.
- **The scripts in `tools/`:** `bash validation/run.sh tools`.
- **Reading, or changing what the default reader accepts:** `real`, which also records the outcome of each real-world file.
- **The peers' comparison on the real-world files:** `peers`, separate from `real` because it takes most of the run's time.
- **Before a release:** `bash validation/release.sh`, which runs the format check, the unit tests on every compiler in `ZPARQ_RELEASE_ZIGS` (for example `"zig016 zig017"`), the `consumer` mode on every compiler but the first, and `run.sh release --tier full`, each once, one log per step; `--dry-run` lists the steps. The bench is not part of it.

## Stages and jobs

Each stage writes its own log. Stages that only read zparq's built binaries and files run side by side, up to `--jobs N` at a time (default 2). Each runs in a systemd scope with one core and an equal share of `--memory GIB` (default 4), so the stages together stay within the memory budget. A build, a stage that times something, and the stages of a mode that must not share the machine run one at a time, after the stages declared before them finish. Timing stages also take the machine-wide lock `/var/tmp/zparq-real-time.lock`. Stage lines, `stages.tsv`, and `report.json` keep the order in which the stages are declared.

## Modes

- **dev**: the ReleaseSafe and ReleaseFast builds, then `real-selftest`, `real-values`, `real-memory`, `conformance`, and `conformance-record` side by side, with `bench-test` (the harness tests of [bench](../bench/README.md)), `stats` (the `nan_count` statistics of the parquet-testing file `floating_orders_nan_count.parquet`), `record-writer-1` to `record-writer-N` (the quick round trip, its files split between the jobs), `ipc` (Arrow IPC streams and files), and `prune` (the pruning check on the pruning fixture; the `integration` mode runs it on the quick tier), then `real-time`, all at the quick tier. The corpus sweeps (`corpus-single-stream`, `corpus-leaks`, `corpus-corrupt`, `corpus-sources`) and the robustness modes are not in `dev`. The `real-time` stage here is report-only: a ratio over its bound is printed as `OVER` and does not fail the run, because a development run shares the machine with other work and its timings move with the load. `real` and `release` enforce the bounds. At the end, a table gives each timed file's zparq and PyArrow time per stream and time ratio, and each file's zparq and PyArrow peak memory and peak ratio. A file without a time bound has dashes in the time columns.
- **integration** (default):
  - `selftest`: the comparators' negative controls (a changed value, a moved null, changed levels, a crash, a float's sign of zero, and a changed or dropped line of a record dump must each fail), the features table, and the validator's own tests (`zig build validate-test`).
  - `unit-budget`: every unit test under 250 ms and every suite under 10 s in Debug, with no failure, leak, or logged error. The timing binaries run with seed 0 unless given `--seed=N`. Times go to `timing-*.tsv`.
  - `values`: physical values against PyArrow, in both the spaced and the dense layout, with null positions and levels.
  - `record-values`, `record-tiny`: the same values read through `RecordBatchReader`, the default reader, against PyArrow, at its default batch size and at one record per batch.
  - `single-stream`: one `RecordBatchReader` over every field, at the default limits, must read every fixture that every column reads.
  - `record-identity`: the default reader's objects equal the spaced whole-column objects byte for byte, at both batch sizes. This is the mapping from batches to one object per leaf and row group.
  - `stream`, `rows`: bounded batches, and complete repeated records read one record per batch, against PyArrow.
  - `oracles`: the same values against parquet-rs, a decoder that shares no code with PyArrow. `record-oracles` and `record-oracles-tiny` run the default reader through the same comparison.
  - `leak-control`: `validate leaks --forced-leak` must fail on a fixture, so the leak check is shown to see a leak.
  - `interop`, `records`: Arrow C Data exchange, record trees, and their lifetimes, read back by PyArrow and DuckDB.
  - `writer`, `writer-2049`, `ingestion`: files zparq writes at 65,537 and at 2,049 rows, read back by PyArrow, DuckDB, and parquet-rs; buffered ingestion and projection against Arrow C++.
  - `ipc`: Arrow IPC streams and files. zparq writes each input as a stream and as a file, with no codec, zstd, and LZ4 frames, plus dictionary and view arrays; PyArrow reads them. PyArrow writes the same kinds and codecs, and zparq reads and rewrites them. Values and schemas must equal the Parquet input's (`checks/ipc_check.py`).
  - `record-writer`: the quick real-world tier and the nested fixtures, read through the reader's Arrow stream and written by the record writer; PyArrow, DuckDB, and parquet-rs must read each output with the input's values.
  - `prune-1` to `prune-N`: the prune check run as one stage per job (`--jobs N`), side by side, the stages taking input files from one shared list, largest first, so each file is checked once and the work evens out; each file draws its cases from its own seed, so every file gets the same cases however the files are split. Random filters on flat fields, each file as written (the `real` mode also checks its copies, below). The filtered stream (`zparq-prune`) must return every row PyArrow keeps, and only rows of the file, in file order. A field that zparq refuses on an unfiltered read is reported as skipped, not counted. A file with no field of an integer, float, string, or binary type has nothing to filter: it is reported and counted as `unfilterable`, not checked; a file with such a field but no checked case fails. `prune_check.py --selftest` runs its negative controls.
  - `leaks-1` to `leaks-N` (one per job, each running its part of every file's failure points, `--part K/N`): every read path, the default reader included, over every file with no leaked byte, then every allocation failed in turn with no leak and no crash.
  - `corrupt-1` to `corrupt-N` (each flipping its part of every file's offsets): every byte of each file flipped in turn (the magic, the pages, the footer, its length, and the trailing magic), for the files of at most 4000 bytes; the two larger fixtures, `dictionary_fallback` (30226 bytes) and `dictionary_v2` (7299 bytes), get 4000 offsets spread evenly over the file; each read through every public read path, the default reader included, ends in a value or an error, with no leak and no crash. A file with no page region, or whose footer length does not fit the file, is skipped, and a skip makes the stage unavailable.
  - `sources`: buffer input and positional file input give identical batches, and identical record batches from the default reader. A file the buffer input refuses must be refused by the file input with the same error.
  - `consumer`: the package, fetched from an archive of the repository's files as a user's project would fetch it, holds exactly the files `.paths` names in `build.zig.zon` and builds and reads in Debug. `release` also builds it in ReleaseFast.
- **conformance**: every file of the pinned parquet-testing corpus, compared with parquet-rs, must give its outcome in `conformance/expected.tsv`; a recorded `differ` also needs zparq's output in `conformance/differ.tsv`. `conformance-record` checks the same outcomes through the default reader. A difference there fails the stage and leaves `expected.tsv` as recorded. The files whose default-reader outcome differs for a documented reason are in `conformance/expected-record.tsv`, which replaces their recorded outcome for that stage only; a stale row fails it. `single-stream` (and `corpus-single-stream`) reads each file through one stream over every field, at the default limits; it fails when that stream refuses a file that every column reads on its own. Then, over the corpus: `leaks` with up to 40 allocation failures per file, `corrupt` with 40 offsets per file on the files recorded `pass` (spread evenly over the file), and `sources`.
- **mutate**: seeded damaged copies of the fixtures and of the corpus files recorded as passing, for `--duration` seconds. About 80% of the cases change page bytes (from the leading magic to the footer) and the rest change the footer; `summary.json` gives the outcome counts per region and the sorted input list. It needs the corpus. `mutate` reads zparq in the spaced layout; `mutate-record` runs the same campaign through the default reader, with the same seed and duration.
- **coverage**: line coverage of `src/` by the unit tests, with kcov; `coverage.tsv` per file. The per-suite kcov data lives in `validation/zig-out/kcov`, reset by each run; the run record keeps the merged report.
- **tools**: `tools/install.sh check all`, and `checks/tools_test.sh`, which exercises the installer against a throwaway root.
- **real**: the real-world corpus of the `real-data` peer (`tools/peers/real-data/corpus.tsv` lists each file with its source, tier, use case, writer, codec, and row and field counts), each streamed with the default options through the default reader, as a consumer reads it (`zparq-stream`, one stream over every top-level field). `--tier quick` (the default) checks the small files, `standard` adds the millions-of-rows files, and `full` is reserved for the multi-GB stream and cold-cache checks, not yet built. `release` runs `standard`. The `prune-real-1` to `prune-real-N` stages check the fixtures and the corpus files of the tier with each file's page-indexed copies too: PyArrow (data pages v1 and v2), DuckDB (uncompressed), and zparq. `expected.tsv` records each file's outcome and its bounds; a row whose values are `pass-rows` checks the row count only, because the digests cover flat fields and nested values are not yet digested:
  - `real-selftest`: the digest comparison on small fixtures, with negative controls that a changed value, a changed null count, and a changed digest each fail.
  - `real-values`: each field's validity, lengths, and values digests equal PyArrow's. The digests do not depend on batch boundaries, so the two streams need not be cut alike.
  - `real-memory`: the peak RSS must stay under the bound of the memory formula in `wiki/Memory-and-Limits.md` for the file's layout (the parsed footer, the stored pages, headers, and stream state of every leaf, the default decode and output budgets, and 32 MiB of slack for the process and libzstd). The footer's parsed size comes from `zparq-stream --footer`. The corpus is the installation named by `ZPARQ_REAL_DATA`, or else the one `tools/.local/installs/real-data/current` points to when the run starts; a run never follows the link again after that. The peak must be under the recorded multiple of PyArrow's peak. Files of at least eight row groups must not grow by more than the slack between the first and last quarter of the run.
  - `real-time`: each file with a recorded time bound, in rounds alternating with PyArrow's `iter_batches` (one thread; one round at `quick`, three at `standard`). A sample streams the file as many times as make the faster reader's sample about half a second (`zparq-stream --repeat N` and `pyarrow-stream --repeat N`, the same N for both readers), and each stream's time is the sample's time less the reader's startup on a small fixture, divided by N. The median ratio must be under the recorded bound. A file with no time bound is not timed. It holds the lock `/var/tmp/zparq-real-time.lock`, as each timed batch of the bench does, so timing runs from different checkouts on one machine wait for each other instead of overlapping; a stage waits at most 20 minutes for it and then fails, naming the lock. Never start `run.sh` itself under that lock: its timing stages would wait on their own parent.

  A file whose recorded outcome is a refusal (`refused:NAME`) passes when it still refuses with that error; its memory and time are then not measured. A file recorded as `pass` is measured and must meet its bounds. Any other outcome fails the stage and names the table row to update.
- **peers**: the peers of `tools/peers` on the real-world files of the tier, each streaming every column, with `zparq-stream` as the reference. The peers must be installed; `release` runs them at `standard`. The timed stages take the machine-wide lock and run alone, as `real-time` does:
  - `real-peers-values`: over the files of the tier, every peer of `tools/peers` (Arrow C++, parquet-rs, PyArrow, DuckDB, Polars, DataFusion, ClickHouse) streams every column to Arrow batches; its digests must equal `zparq-stream`'s, and each peer's outcome must be the one recorded in `real/peers.tsv`. A file with nested fields has no digest, so its peers are recorded as `unsupported:nested`; a file that `zparq-stream` refuses under the default options is recorded as `refused:NAME` for each peer.
  - `real-peers`: the same readers timed in one batch over the same files, one thread each, in rotating order, under a one-core quota and the machine-wide timing lock. Each peer's time ratio to zparq and peak ratio must lie within the bounds recorded in `real/peers.tsv`. `zparq-stream`'s time must stay under the recorded ratio to the fastest peer (`fastest_ratio_max` in `real/expected.tsv`).
  - `real-peers-default`: the same runs with each tool's default threads, under a two-core quota. It reports the table and is not gated.
  - `real-dictionary-values`: each byte-array field, exported as a dictionary (`--dictionary`), has the digests of PyArrow's `read_dictionary` values, decoded. The other fields have the plain digests.
  - `real-dictionary-cost`: the dictionary export's peak against PyArrow's `read_dictionary` peak, under the same bound and growth check as `real-memory`, and its time against PyArrow's dictionary read in alternating rounds, under the same lock as `real-time`. Its bounds are in `real/dictionary.tsv`.
  - `real-view-values`: each byte-array field, exported as a view array (`--views`), has the digests of PyArrow's plain values. The other fields have the plain digests. The interop check (integration mode) reads a view stream through PyArrow and DuckDB.

The adapters and the validator are built ReleaseSafe, so undefined behavior in zparq becomes a crash a check sees. `real-time` alone uses a ReleaseFast build of the stream adapter (`real-build`), so its ratios measure the build users run. Builds go to `validation/zig-out/`.

`ZPARQ_ZIG` names the Zig command that builds them (default `zig`, for example `ZPARQ_ZIG=zig017`). The run passes the optimize mode in the spelling of that compiler: Zig 0.17 names them `safe` and `fast`, Zig 0.16 `ReleaseSafe` and `ReleaseFast`.

The real-world checks (`checks/real_data.py` and `checks/real_peers.py`) run zparq with `GLIBC_TUNABLES=glibc.malloc.hugetlb=1:glibc.malloc.mmap_threshold=33554432` (`zparq_env` in `checks/real_data.py`), because zparq's large page bodies are fresh allocations: huge pages fault them in more cheaply, and with a 32 MiB mmap threshold glibc serves bodies below it from the heap and reuses freed memory instead of unmapping it. The peers keep their own allocators and environment, and a value already in `GLIBC_TUNABLES` stays, with this setting appended.

## Outcomes against parquet-rs

`checks/oracles.py` classifies each file, from worst to best: `crash` (zparq died or hung), `differ` (both decoded a column to different values), `peer-crash` (parquet-rs died or hung; never agreement), `peer-reject` or `peer-column-error` (parquet-rs failed where zparq read), `zparq-reject` or `unsupported:NAME` (zparq returned a named error where parquet-rs read), `both-reject`, `both-column-error`, and `pass`. Both readers run under a 1 GiB address-space limit with no core files.

- **Conformance** fails when an outcome changes, a file has no recorded outcome, or zparq crashes. `--bless` records outcomes for new files only, never a crash or a difference. A recorded `differ` or `peer-*` row is written by hand, with its evidence in the reason column. A recorded `differ` also fails when zparq's output on the file differs from its line in `conformance/differ.tsv`; a failure prints the current line to copy in once the change is intended. A recorded `peer-reject` file that zparq reads is also checked against PyArrow, and against DuckDB for a column PyArrow refuses (spaced layout only). `data/flba12_timestamp.parquet` has no independent reader: PyArrow refuses its annotation and DuckDB cannot read its statistics, so its values are not checked.
- **Mutation** fails on any crash or difference, and on any disagreement that neither `mutate/rules.tsv` nor the undamaged original explains: when parquet-rs fails and zparq reads every column it can exactly as it reads the original, zparq is right. A failing case is kept as `mutate/unexplained-CASE.parquet` with its description; `--seed N` and `oracles.py mutate --case K` reproduce it.

`conformance/features.tsv` lists every feature zparq claims with the checks behind it; `checks/features.py` fails when a feature has no check or a reference does not resolve.

## Run records

Each run creates a directory under `tmp/validation/` (or `--output DIR`) with one log per stage, `stages.tsv`, and `report.json`: the state (`pass`, `incomplete`, or `fail`), the modes, the options of the run (seed, duration, jobs, memory, tier, input files), the Git revision and changed paths, the Zig version, every installed peer's version and identity, each stage's state, time, first failure line (or last line), and the counts on its last line, and each mutation campaign's summary. A passing run keeps its logs, `stages.tsv`, and `report.json`; it removes the Parquet files that the writer, ingestion, and record checks wrote, and the consumer's archive. A stage whose peer is not installed is `unavailable` and makes the run `incomplete`; `--strict`, which `release` sets, makes that a failure. After a failed build, every stage that runs zparq's binaries is `skipped`, and the run fails.

## Layout

`validation/build.zig` repeats the test roots and the module setup of the root `build.zig`, because the checks need the timing runner and the LLVM backend, which the root build does not use. A change to a test root or to a system library is made in both places.

```text
validation/
  run.sh, build.zig, build.zig.zon
  program.zig        one program, compiled once, that runs as each command by its name:
                      zparq-dump, zparq-rewrite, zparq-record-write, zparq-ingest, zparq-stream, and validate
  validate.zig        in-process checks: leaks, corrupt, sources, single-stream (and its own tests)
  adapters/           dump, rewrite, record-write, ingest, stream (the default reader's Arrow stream, for real), ipc-write and ipc-rewrite (Arrow IPC streams and files), annotation (the UTF-8 rule both writers share), and the C Data library the checks drive
  checks/             comparators and their self-tests, the record identity check, the Arrow equality helper and the DuckDB row difference (equality.py), the dump runners (dumps.py), the installer test, the features check, the real-file checks (real_data.py), and the peers on the real files (real_peers.py)
  conformance/        expected.tsv (corpus outcomes), expected-record.tsv (default-reader overrides), differ.tsv (zparq's output for recorded differs), features.tsv (feature to checks)
  mutate/rules.tsv    explained disagreements on damaged files
  real/expected.tsv   the real-world files: recorded outcome and bounds
  real/peers.tsv      each peer's recorded outcome and time and peak ratio bounds, per real-world file
  consumer/           the project that depends on zparq as a user's would, and expected.txt, its whole output on nested.parquet
  unit/               the timing test runner
```
