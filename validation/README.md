# Validation

Checks of zarrow beyond its unit tests: whole files, independent readers, damaged input, memory, coverage, and the package as a dependency. Unit tests live in `tests/` and beside the code; the comparison readers are installed by [tools](../tools/README.md). Validation is a developer tool: the root `build.zig` knows nothing of it and the package does not contain it.

```bash
bash tools/install.sh build python parquet-rs arrow-cpp parquet-testing kcov
bash validation/run.sh                       # integration
bash validation/run.sh conformance mutate    # several modes in one run
bash validation/run.sh release               # everything, with a five-minute campaign
bash validation/run.sh -- extra.parquet      # add files to the value, leak, and source checks
```

## Which check to run

- **During an edit:** the unit tests it touches, `zig build test -Dtest-filter=TEXT` (`-Dtest-suite=public|internal|all`).
- **When a change is complete:** `zig build test` in Debug and ReleaseFast, then `bash validation/run.sh` once.
- **Reading or decoding:** add `conformance` and `mutate`.
- **The scripts in `tools/`:** `bash validation/run.sh tools`.
- **Before a release:** `bash validation/run.sh release`.

## Modes

- **integration** (default):
  - `selftest`: the comparators' negative controls (a changed value, a moved null, changed levels, and a crash must each fail), and the features table.
  - `unit-budget`: every unit test under 250 ms and every suite under 10 s in Debug, with no failure, leak, or logged error. Times go to `timing-*.tsv`.
  - `values`, `stream`: physical values, null positions, levels, and bounded batches against PyArrow.
  - `oracles`: the same values against parquet-rs, a decoder that shares no code with PyArrow.
  - `interop`, `records`: Arrow C Data exchange, record trees, and their lifetimes, read back by PyArrow and DuckDB.
  - `writer`, `ingestion`: files zarrow writes, read back by PyArrow and DuckDB; buffered ingestion and projection against Arrow C++.
  - `leaks`: every read path over every file with no leaked byte, then every allocation failed in turn with no leak and no crash.
  - `corrupt`: every byte of each page region flipped in turn; each read ends in a value or an error, with no leak and no crash.
  - `sources`: buffer input and positional file input give identical batches.
  - `consumer`: the package, fetched from an archive of the repository's files as a user's project would fetch it, builds and reads in Debug and ReleaseFast.
- **conformance**: every file of the pinned parquet-testing corpus, compared with parquet-rs, must give its outcome in `conformance/expected.tsv`; then `leaks`, `corrupt`, and `sources` over the corpus.
- **mutate**: seeded damaged copies of the fixtures and of the corpus files recorded as passing, for `--duration` seconds.
- **coverage**: line coverage of `src/` by the unit tests, with kcov; `coverage.tsv` per file.
- **tools**: `tools/install.sh check all`, and `checks/tools_test.sh`, which exercises the installer against a throwaway root.

The adapters and the validator are built ReleaseSafe, so undefined behavior in zarrow becomes a crash a check sees. Builds go to `validation/zig-out/`.

## Outcomes against parquet-rs

`checks/oracles.py` classifies each file, from worst to best: `crash` (zarrow died or hung), `differ` (both decoded a column to different values), `peer-reject` or `peer-column-error` (parquet-rs failed where zarrow read), `zarrow-reject` or `unsupported:NAME` (zarrow returned a named error where parquet-rs read), `both-reject`, `both-column-error`, and `pass`.

- **Conformance** fails when an outcome changes, a file has no recorded outcome, or zarrow crashes. `--bless` records outcomes for new files only, never a crash or a difference. A recorded `differ` or `peer-*` row is written by hand, with its evidence in the reason column.
- **Mutation** fails on any crash or difference, and on any disagreement that neither `mutate/rules.tsv` nor the undamaged original explains: when parquet-rs fails and zarrow reads every column it can exactly as it reads the original, zarrow is right. A failing case is kept as `mutate/unexplained-CASE.parquet` with its description; `--seed N` and `oracles.py mutate --case K` reproduce it.

`conformance/features.tsv` lists every feature zarrow claims with the checks behind it; `checks/features.py` fails when a feature has no check or a reference does not resolve.

## Run records

Each run creates a directory under `tmp/validation/` (or `--output DIR`) with one log per stage, `stages.tsv`, and `report.json`: the state (`pass`, `incomplete`, or `fail`), the modes, the Git revision and changed paths, the Zig version, every installed peer's version and identity, and each stage's state, time, and last line. A stage whose peer is not installed is `unavailable` and makes the run `incomplete`; `--strict`, which `release` sets, makes that a failure.

## Layout

```text
validation/
  run.sh, build.zig, build.zig.zon
  validate.zig        in-process checks: leaks, corrupt, sources
  adapters/           dump, rewrite, ingest, and the C Data library the checks drive
  checks/             comparators and their self-tests, the installer test, the features check
  conformance/        expected.tsv (corpus outcomes), features.tsv (feature to checks)
  mutate/rules.tsv    explained disagreements on damaged files
  consumer/           the project that depends on zarrow as a user's would
  unit/               the timing test runner
```
