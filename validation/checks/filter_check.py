"""Filters on files of any writer: a reader may leave out no row that a filter keeps.

    filter_check.py --validate BIN [--cases N] FILE...

`validate filter` reads each file under random filters, by its statistics and its page index. It
holds the rows that come back against the same rows of whole columns, and says where they are.
PyArrow evaluates the same filters on every row, and each row that it keeps must be among them.
A filter has one or two terms on top-level columns, and a literal is a value of its column.
"""

import argparse
import functools
from pathlib import Path
import random
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).parent))  # python -I leaves it out
import single_thread  # noqa: F401
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from equality import leaf_count, plain_leaf

LONGEST_LITERAL = 4096
COMPARISONS = {"eq": pc.equal, "lt": pc.less, "le": pc.less_equal, "gt": pc.greater, "ge": pc.greater_equal}


def compared(column):
    """A column as the values that a filter compares, or None when it has no such type."""
    kind = column.type
    if pa.types.is_temporal(kind):
        return column.cast(pa.int32() if kind.bit_width == 32 else pa.int64())
    known = pa.types.is_integer(kind) or pa.types.is_float32(kind) or pa.types.is_float64(kind) or kind in (pa.string(), pa.binary())
    return column if known else None


def literal(rng, column):
    """The least or the greatest value of a column half the time, where bounds are met, or any other. No NaN."""
    present = column.drop_null()
    if pa.types.is_floating(column.type):
        present = present.filter(pc.invert(pc.is_nan(present)))
    if not len(present):
        return None
    choice = rng.random()
    value = pc.min(present) if choice < 0.25 else pc.max(present) if choice < 0.5 else present[rng.randrange(len(present))]
    return pa.scalar(value.as_py()[:LONGEST_LITERAL], value.type) if kind_letter(value.type) == "x" else value


def kind_letter(kind):
    return "f" if pa.types.is_floating(kind) else "u" if pa.types.is_unsigned_integer(kind) else "i" if pa.types.is_integer(kind) else "x"


def text(value):
    """A literal in the words of `validate filter`."""
    given = value.as_py()
    given = given.encode() if isinstance(given, str) else given
    return kind_letter(value.type) + (given.hex() if isinstance(given, bytes) else repr(given))


def term(rng, number, column):
    """A term on a field, and the rows that it keeps."""
    low, high = literal(rng, column), literal(rng, column)
    op = rng.choice(["is_null", "is_not_null", "between", *COMPARISONS])
    if low is None or op.startswith("is"):
        op = op if op.startswith("is") else "is_null"
        return f"{number} {op}", pc.is_null(column) if op == "is_null" else pc.is_valid(column)
    if op != "between":
        return f"{number} {op} {text(low)}", COMPARISONS[op](column, low)
    if low.as_py() > high.as_py():
        low, high = high, low
    return f"{number} between {text(low)} {text(high)}", pc.and_(pc.greater_equal(column, low), pc.less_equal(column, high))


def columns_of(path):
    """The columns that a filter can name, by their numbers. An INT96 has no order."""
    file = pq.ParquetFile(path)
    found, leaf = {}, 0
    for number, field in enumerate(file.schema_arrow):
        if not pa.types.is_nested(field.type) and file.schema.column(leaf).physical_type != "INT96":
            found[number] = functools.cache(lambda name=field.name: compared(plain_leaf(file.read(columns=[name]).column(0).combine_chunks())))
        leaf += leaf_count(field.type)
    return file.metadata, found


def check(validate, path, cases):
    """The faults of a file, and how many rows its filters left out."""
    rng = random.Random(path.name)
    metadata, columns = columns_of(path)
    filters = []
    for _ in range(cases):
        numbers = [number for number in rng.sample(sorted(columns), min(len(columns), 2 if rng.random() < 0.33 else 1)) if columns[number]() is not None]
        if numbers:
            texts, masks = zip(*(term(rng, number, columns[number]()) for number in numbers))
            filters.append((",".join(texts), pc.fill_null(functools.reduce(pc.and_, masks), False)))
    if not filters:
        return [], 0
    done = subprocess.run(["prlimit", "--core=1", "--", validate, "filter", path, *(text for text, _ in filters)], capture_output=True, text=True, timeout=600)
    if done.returncode:
        return [f"{(done.stdout[-200:] + done.stderr[-300:]).strip()} (exit {done.returncode}) of {[text[:80] for text, _ in filters]}"], 0
    first = [0]
    for group in range(metadata.num_row_groups):
        first.append(first[-1] + metadata.row_group(group).num_rows)
    read, found = [0] * len(filters), [0] * len(filters)
    for line in done.stdout.splitlines():
        number, group, start, end = map(int, line.split("\t"))
        read[number] += end - start
        found[number] += pc.sum(filters[number][1].slice(first[group] + start, end - start)).as_py() or 0
    kept = [pc.sum(mask).as_py() or 0 for _, mask in filters]
    faults = [f"{text[:200]}: {all_rows - rows} rows that match are not read" for (text, _), all_rows, rows in zip(filters, kept, found) if all_rows != rows]
    return faults, len(filters) * metadata.num_rows - sum(read)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--validate", required=True)
    parser.add_argument("--cases", type=int, default=8)
    parser.add_argument("files", nargs="+", type=Path)
    args = parser.parse_args()
    failures = skipped = 0
    for path in args.files:
        try:
            faults, rows = check(args.validate, path, args.cases)
        except (pa.ArrowException, OSError) as error:
            print(f"skip\t{path}: PyArrow does not read it: {str(error)[:100]}")
            continue
        skipped += rows
        failures += len(faults)
        print("\n".join(f"FAIL\t{path}: {fault}" for fault in faults) or f"pass\t{path}\t{rows} rows left out", flush=True)
    if not skipped:
        failures += 1
        print("FAIL\tno filter left out a row")
    print(f"files={len(args.files)} skipped_rows={skipped} failures={failures}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
