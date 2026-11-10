"""Equality of Arrow data for the checks, down to the bits of each float.

PyArrow's equals counts -0.0 as 0.0 and so drops the sign of a zero, so a
reader or writer that lost the sign would pass. Top-level float columns are
compared by their bytes; every other column by PyArrow's equals.
"""

import pyarrow as pa


def equal_values(expected, actual):
    """Whether two tables have the same schema, row count, null positions, and values."""
    if expected.num_rows != actual.num_rows or not expected.schema.equals(actual.schema, check_metadata=False):
        return False
    for left, right in zip(expected.columns, actual.columns, strict=True):
        left, right = left.combine_chunks(), right.combine_chunks()
        if not pa.types.is_floating(left.type):
            if not left.equals(right):
                return False
            continue
        valid = left.is_valid().to_pylist()
        if valid != right.is_valid().to_pylist():
            return False
        width = left.type.bit_width // 8
        for i, present in enumerate(valid):
            if present:
                a = memoryview(left.buffers()[1])[(left.offset + i) * width: (left.offset + i + 1) * width]
                b = memoryview(right.buffers()[1])[(right.offset + i) * width: (right.offset + i + 1) * width]
                if a != b:
                    return False
    return True


def equal_array(expected, actual):
    """equal_values for one array."""
    return equal_values(pa.table({"value": expected}), pa.table({"value": actual}))


def row_difference(connection, source, target, columns="*", target_columns="*"):
    """How many rows differ between two Parquet files, counted in both directions
    by DuckDB. EXCEPT ALL keeps duplicates, so a repeated row counts. `columns`
    selects the source's columns for the comparison, as a SQL list, and
    `target_columns` the target's, so that both sides can be cast alike."""
    return connection.execute(
        f"SELECT count(*) FROM ((SELECT {columns} FROM read_parquet(?) EXCEPT ALL SELECT {target_columns} FROM read_parquet(?)) "
        f"UNION ALL (SELECT {target_columns} FROM read_parquet(?) EXCEPT ALL SELECT {columns} FROM read_parquet(?)))",
        [str(source), str(target), str(target), str(source)],
    ).fetchone()[0]
