"""Random tables written by zparq, read by PyArrow and by parquet-rs.

`validate random --keep DIR` writes each case as a Parquet file, and its source beside
it as an Arrow IPC file. PyArrow must read the same schema and values from both. The null
count, minimum, and maximum that a file states for a column chunk must be those of the
source's rows, or a shorter bound of a long byte array. parquet-rs must read the same
physical values, nulls, and levels from the Parquet file as zparq does.

The directory keeps the files of a failed run.
"""

import argparse
from pathlib import Path
import subprocess
import sys

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.ipc as ipc
import pyarrow.parquet as pq

from equality import equal_values, plain_field


def nullable(field):
    """The field, nullable at every depth. PyArrow casts no struct with nulls to a type whose
    fields have none."""
    kind = field.type
    if pa.types.is_struct(kind):
        kind = pa.struct([nullable(child) for child in kind])
    elif pa.types.is_map(kind):
        kind = pa.map_(nullable(kind.key_field).type, nullable(kind.item_field))
    elif pa.types.is_list(kind):
        kind = pa.list_(nullable(kind.value_field))
    return pa.field(field.name, kind)


def bounds(column):
    """The least and the greatest value of a column without its nulls and NaNs, or None when
    nothing is left or Arrow has no order for the type. Dates and times are their integers."""
    column = column.drop_null()
    if pa.types.is_temporal(column.type):
        column = column.cast(pa.int32() if column.type.bit_width == 32 else pa.int64())
    try:
        if pa.types.is_floating(column.type):
            column = column.filter(pc.invert(pc.is_nan(column)))
        both = pc.min_max(column).as_py()
    except pa.ArrowNotImplementedError:
        return None
    return (both["min"], both["max"]) if len(column) else None


def encoded(value):
    return value.encode() if isinstance(value, str) else value


def statistics_faults(file, source):
    """What the statistics of the flat columns get wrong, and how many bounds were compared."""
    faults, compared = [], 0
    leaves = {file.schema.column(i).path: i for i in range(len(file.schema))}
    first = 0
    for g in range(file.num_row_groups):
        group = file.metadata.row_group(g)
        rows = source.slice(first, group.num_rows)
        first += group.num_rows
        for name in source.column_names:
            stated = group.column(leaves[name]).statistics if name in leaves else None
            if stated is None:
                continue
            column = rows[name]
            place = f"row group {g}, column {name} ({column.type})"
            if stated.has_null_count and stated.null_count != column.null_count:
                faults.append(f"{place}: {stated.null_count} nulls stated, {column.null_count} there")
            true = bounds(column) if stated.has_min_max else None
            if true is None:
                continue
            compared += 1
            raw = pa.types.is_temporal(column.type)
            low, high = (stated.min_raw, stated.max_raw) if raw else (encoded(stated.min), encoded(stated.max))
            least, greatest = encoded(true[0]), encoded(true[1])
            whole = low == least and high == greatest
            # A bound of bytes may be cut: the least to a prefix, the greatest to a prefix with
            # its last byte raised.
            cut = isinstance(low, bytes) and least.startswith(low) and high >= greatest and (high == greatest or greatest.startswith(high[:-1]))
            if not whole and not cut:
                faults.append(f"{place}: {low!r} to {high!r} stated, {least!r} to {greatest!r} there")
    return faults, compared


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--validate", required=True, type=Path)
    parser.add_argument("--zparq", required=True, type=Path)
    parser.add_argument("--parquet-rs", required=True, type=Path)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--seed", required=True)
    parser.add_argument("--cases", default="300")
    args = parser.parse_args()
    args.directory.mkdir(parents=True)
    subprocess.run([args.validate, "random", "--seed", args.seed, "--cases", args.cases, "--keep", args.directory], check=True)
    files = sorted(args.directory.glob("*.parquet"), key=lambda path: int(path.stem))
    failures = values = 0
    for path in files:
        source = ipc.open_file(path.with_suffix(".arrow")).read_all()
        file = pq.ParquetFile(path)
        schema = pa.schema([plain_field(field) for field in source.schema])
        common = pa.schema([nullable(field) for field in schema])
        source = source.cast(common)
        faults, compared = statistics_faults(file, source)
        values += compared
        if not schema.equals(file.schema_arrow, check_metadata=False):
            faults.append(f"the schema differs from the source's: {file.schema_arrow}")
        elif not equal_values(source, file.read().cast(common)):
            faults.append("values differ from the source")
        for fault in faults:
            failures += 1
            print(f"FAIL\t{path.name} (case {path.stem} of seed {args.seed}): {fault}", flush=True)
    if not files or values == 0:
        print("FAIL\tnothing was compared")
        failures += 1
    print(f"PyArrow: {len(files)} files, {values} bounds, {failures} failures", flush=True)
    other = subprocess.run([sys.executable, "-B", Path(__file__).with_name("oracles.py"), "compare", "--zparq", args.zparq, "--parquet-rs", args.parquet_rs, *files], check=False)
    return 1 if failures or other.returncode else 0


if __name__ == "__main__":
    sys.exit(main())
