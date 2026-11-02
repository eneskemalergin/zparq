"""Check stream adapters against PyArrow's digests, on a multi-batch file.

tools/install.sh runs this before it publishes an adapter. Each --stream takes a
name and a quoted command; the command must print what stream_common.py prints.
The fixture has 150,000 rows in three row groups, with nulls, empty strings,
multi-byte text, dates, timestamps, and binary values. For the whole file and
for a column subset, the adapter's FIELD lines must equal those that PyArrow
gives for the same file, and a digest run must span at least three batches.
Needs PyArrow, and the stream_common module next to tools/peers/py.
"""

import argparse
import os
from pathlib import Path
import shlex
import subprocess
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "py"))

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from stream_common import BATCH_ROWS, Consumer, file_order  # noqa: E402

ROWS = 150_000
SUBSET = "label,flag,stamp,blob"


def write_fixture(path):
    rows = range(ROWS)
    table = pa.table(
        {
            "id": pa.array(rows, pa.int64()),
            "amount": pa.array([None if i % 11 == 0 else i * 0.25 for i in rows], pa.float64()),
            "flag": pa.array([None if i % 5 == 0 else i % 3 == 0 for i in rows], pa.bool_()),
            "label": pa.array(
                [None if i % 13 == 0 else ("" if i % 7 == 0 else f"v{i % 1000}é") for i in rows], pa.string()
            ),
            "day": pa.array([None if i % 17 == 0 else i % 20000 for i in rows], pa.date32()),
            "stamp": pa.array([i * 1000 for i in rows], pa.timestamp("us")),
            "small": pa.array([(i % 300) - 150 if i % 19 else None for i in rows], pa.int16()),
            "blob": pa.array([None if i % 23 == 0 else bytes([i % 256, (i // 256) % 256]) for i in rows], pa.binary()),
        }
    )
    pq.write_table(table, path, row_group_size=60_000)


def reference(path, wanted):
    reader = pq.ParquetFile(path)
    names = file_order(reader.schema_arrow.names, wanted)
    consumer = Consumer(names, digest=True)
    for batch in reader.iter_batches(batch_size=BATCH_ROWS, columns=names, use_threads=False):
        consumer.feed(batch)
    return consumer


def run_adapter(command, path, wanted, digest):
    argv = shlex.split(command)
    if digest:
        argv.append("--digest")
    if wanted is not None:
        argv += ["--columns", wanted]
    result = subprocess.run(argv + [str(path)], capture_output=True, text=True, timeout=300)
    if result.returncode:
        raise AssertionError(f"exit {result.returncode}: {result.stderr.strip()[-400:]}")
    return result.stdout.splitlines()


def check(name, command, path):
    failures = []
    for wanted in (None, SUBSET):
        label = "all columns" if wanted is None else f"columns {wanted}"
        want = reference(path, wanted)
        lines = run_adapter(command, path, wanted, digest=True)
        head = lines[0] if lines else ""
        if not head.startswith(f"pass rows={ROWS} batches="):
            failures.append(f"{label}: first line {head!r}")
            continue
        batches = int(head.rsplit("=", 1)[1])
        before = len(failures)
        if batches < 3:
            failures.append(f"{label}: {batches} batches, expected at least 3")
        fields = lines[1:]
        if fields != [field.line() for field in want.fields]:
            for ours, theirs in zip(fields, [field.line() for field in want.fields]):
                if ours != theirs:
                    failures.append(f"{label}: {ours.split()[2]!r} differs: {ours.split()[3:]} against {theirs.split()[3:]}")
                    break
            else:
                failures.append(f"{label}: {len(fields)} FIELD lines against {len(want.fields)}")
        if len(failures) == before:
            print(f"PASS {name}: {label}, {len(fields)} fields, digests equal to PyArrow's, {batches} batches")
    # The timed form reads the same file and reports the row count.
    timed = run_adapter(command, path, None, digest=False)
    if not timed or not timed[0].startswith(f"pass rows={ROWS} batches="):
        failures.append(f"timed run: {timed[:1]!r}")
    return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--stream", action="append", nargs=2, metavar=("NAME", "COMMAND"), default=[])
    parser.add_argument("--fixture-dir", type=Path, required=True)
    args = parser.parse_args()
    if not args.stream:
        parser.error("select at least one adapter")
    args.fixture_dir.mkdir(parents=True, exist_ok=True)
    path = args.fixture_dir / "stream_fixture.parquet"
    if path.exists():
        raise FileExistsError(path)
    write_fixture(path)
    bad = 0
    for name, command in args.stream:
        failures = check(name, command, path)
        for failure in failures:
            print(f"FAIL {name}: {failure}")
        bad += bool(failures)
    if bad:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
