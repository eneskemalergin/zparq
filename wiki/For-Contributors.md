# For contributors

`zig build test` is all you need for most changes. The longer checks, against other readers and real files, are optional. They need Linux and about 8 GB of downloads and builds.

## Build and test

The unit tests are in `src/`, beside the code, and in `tests/`, for the public API. They take less than a minute and need nothing but Zig and the compression libraries.

```sh
zig build test --summary all                         # in Debug
zig build test -Doptimize=ReleaseFast --summary all  # `fast` on Zig 0.17
zig build test -Dtest-suite=public -Dtest-filter=footer
zig build fmt                                        # check the formatting
```

`-Dtest-suite` can be `public`, `internal`, or `all`, and `-Dtest-filter` takes part of a test's name. A test that leaks memory fails.

## The folders

- **`src/`**: the library. `root.zig` exports the public API, and everything else is internal.
- **`tests/`**: tests of the public API. `tests/data` has small files, written by PyArrow, DuckDB, and fastparquet.
- **`examples/`**: the programs in this wiki.
- **`docs/api.md`**: the API reference.
- **`validation/`**: checks against other readers. **`tools/`** installs those readers, and **`bench/`** measures them.

A project that depends on zparq downloads only `src/`, `tests/`, `docs/`, and the build files.

## Check a change

To compare zparq with other readers, install them first. The script puts them into the checkout and checks each download against a pinned hash. It is made for Fedora; [`tools/README.md`](https://github.com/eneskemalergin/zparq/blob/main/tools/README.md) lists what it needs.

```sh
bash tools/install.sh build all
```

Then run the checks. They are split into stages, and a stage runs again only when something that it depends on has changed:

- **`bash validation/run.sh`** compares files read and written with other tools, and tries random tables, damaged files, and failing allocations. It takes 4 to 6 minutes, or less if you name stages, such as `run.sh read write`.
- **`bash validation/run.sh release`** adds larger files and the test coverage, and takes 6 to 8 minutes. It is run before a change is merged.
- **`--times 10`** makes ten times as many random and damaged files. Use it after a change to a parser.

[`validation/README.md`](https://github.com/eneskemalergin/zparq/blob/main/validation/README.md) describes the stages. The logs are in `tmp/validation/`.

## What CI does

Every pull request and every push to `main` runs the unit tests on Ubuntu, with Zig 0.16 and 0.17 on x86-64 and with Zig 0.16 on ARM64. CI also reads random tables and damaged files, and uses the source package from an empty project. It runs only the parts that a change needs, so a change to the documents takes seconds. The comparison with other readers is not part of it.

## Measure a change

Two builds of the same code can differ by 10% in time, just because the compiler placed a loop at another address. Compare the number of instructions as well, which does not vary:

```sh
python3 bench/compare.py main            # this tree against main, about a minute
python3 bench/bench.py run columns       # zparq against the other readers, about two minutes
python3 bench/report.py                  # update the tables in README.md, bench/, and this wiki
```

`compare.py` prints time, instructions, and peak memory of both versions. If a change is meant to need more or fewer instructions, `validation/checks/work.py --record` stores the new counts.

## Principles

- If zparq cannot read a file correctly, it returns an error. It never returns wrong values.
- It has no size limits of its own.
- It starts no threads and opens no files.
- Files that it writes must give the same values in at least two other readers.
- `CHANGELOG.md` mentions every change that users notice.
