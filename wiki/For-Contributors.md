# For contributors

How to build zparq, test a change, and see what it does to files, speed, and memory.

## Build and test

`zig build test` runs the unit tests: those beside the code in `src/`, and those that use the public API alone, in `tests/`. They need no Python, no network, and no large files.

```sh
zig build test --summary all                         # in Debug
zig build test -Doptimize=ReleaseFast --summary all  # as programs run it; `fast` on Zig 0.17
zig build test -Dtest-suite=public -Dtest-filter=footer
zig build fmt                                        # the formatting of every shipped file
```

- `-Dtest-suite` takes `public`, `internal`, or `all`, and `-Dtest-filter` a part of a test's name.
- The tests check every allocation: one that is not freed fails the test that made it.

## The folders

- **`src/`**: the library. `root.zig` exports the public names, and the rest is internal.
- **`tests/`**: tests of the public API, by subject. `tests/data` has the small files that they and this wiki read.
- **`examples/`**: the programs of this wiki.
- **`docs/api.md`**: every public name, with what it borrows, owns, and returns.
- **`validation/`**: the long checks against other readers. **`tools/`** installs those readers, and **`bench/`** times them.

The package that a project fetches holds `src/`, `tests/`, `docs/`, and the build files.

## Check a change

The comparisons need the other readers and the real files, about 8 GB in all. `tools/install.sh` builds and downloads them into the checkout, each pinned by its digest:

```sh
bash tools/install.sh build all
```

There are four commands. A stage that passed is not run again until one of its inputs changes, so a small change costs its own stages:

- **`bash validation/run.sh dev`**, about a minute, while you work: the test corpus against parquet-rs, the small real files against PyArrow, and the instructions that 48 recorded runs take.
- **`bash validation/run.sh release`**, ten to fifteen minutes, before a change is merged: also random tables, damaged files, failed allocations, leaks, and the files that zparq writes, read back by three readers.
- **`bash validation/run.sh peers`**, after a change to `tools/`: the values of seven other readers on the real files.
- **`--deep`** runs every check in its longest form, after a change to a parser or to a bounds check.

`validation/README.md` describes each stage. A run leaves its logs in `tmp/validation/`.

## Measure a change

Time alone misleads: the same program can take a tenth more or less from one build to the next, by where its loops lie in memory. So the checks count instructions, which repeat, and a claim about speed needs both numbers from one run:

```sh
python3 bench/compare.py main            # this tree against main, about a minute
python3 bench/bench.py run columns       # zparq beside the other readers, about two minutes
python3 bench/report.py                  # the tables of README.md, bench/, and this wiki
```

`compare.py` reads and writes a set of files with both versions in turns, and prints time, instructions, and peak memory. When a change is meant to cost or save work, `validation/checks/work.py --record` writes the new counts. `bench/README.md` says how the [published numbers](Performance) are taken.

## Rules that a change keeps

- A file that zparq cannot read ends in a named error. It never gives values that the file does not hold.
- Every buffer has a limit, and every limit a name.
- zparq starts no threads and opens nothing on its own.
- What zparq writes is standard Parquet, and at least two other readers get the same values from it.
- A change of the API or of written files is in `CHANGELOG.md`.
