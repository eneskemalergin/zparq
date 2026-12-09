"""Equality of Arrow data for the checks, down to the bits of each float.

PyArrow's equals counts -0.0 as 0.0 and so drops the sign of a zero, so a
reader or writer that lost the sign would pass, and it counts a NaN in a nested
column as different from itself. So floats are compared as integers of their
width, at every depth, and the other values by PyArrow's equals.
"""

import pyarrow as pa


def equal_values(expected, actual):
    """Whether two tables have the same schema, row count, null positions, and values."""
    if expected.num_rows != actual.num_rows or not expected.schema.equals(actual.schema, check_metadata=False):
        return False
    for left, right in zip(expected.columns, actual.columns, strict=True):
        bits = bits_type(left.type)
        if bits != left.type:
            left, right = (pa.chunked_array([chunk.view(bits) for chunk in side.chunks], bits) for side in (left, right))
        if not left.equals(right):
            return False
    return True


def bits_type(kind):
    """The type with an unsigned integer of the same width in place of each float."""
    if pa.types.is_floating(kind):
        return {16: pa.uint16(), 32: pa.uint32(), 64: pa.uint64()}[kind.bit_width]
    if pa.types.is_struct(kind):
        return pa.struct([bits_field(field) for field in kind])
    if pa.types.is_map(kind):
        return pa.map_(bits_field(kind.key_field), bits_field(kind.item_field))
    if pa.types.is_list(kind):
        return pa.list_(bits_field(kind.value_field))
    if pa.types.is_large_list(kind):
        return pa.large_list(bits_field(kind.value_field))
    return kind


def bits_field(field):
    return field.with_type(bits_type(field.type))


def equal_array(expected, actual):
    """equal_values for one array."""
    return equal_values(pa.table({"value": expected}), pa.table({"value": actual}))


def plain_uuids(table):
    """The table with each UUID column as its 16 bytes: zparq exports a UUID as those, and
    PyArrow reads one as an extension type over them."""
    columns = [pa.chunked_array([chunk.storage for chunk in column.chunks], column.type.storage_type) if isinstance(column.type, pa.BaseExtensionType) else column
               for column in table.columns]
    fields = [field.with_type(column.type) for field, column in zip(table.schema, columns)]
    return pa.Table.from_arrays(columns, schema=pa.schema(fields))


def plain_type(kind):
    """The type Parquet stores for `kind`: the Arrow metadata of a file (large
    offsets, views, dictionaries, zone names) is not stored in Parquet, and the
    reader does not export it, so the source is compared in this form."""
    if pa.types.is_large_string(kind) or pa.types.is_string_view(kind):
        return pa.string()
    if pa.types.is_large_binary(kind) or pa.types.is_binary_view(kind):
        return pa.binary()
    if pa.types.is_dictionary(kind):
        return plain_type(kind.value_type)
    if pa.types.is_timestamp(kind):
        return pa.timestamp(kind.unit, tz=None if kind.tz is None else "UTC")
    if pa.types.is_list(kind) or pa.types.is_large_list(kind):
        return pa.list_(plain_field(kind.value_field))
    if pa.types.is_map(kind):
        return pa.map_(plain_type(kind.key_type), plain_field(kind.item_field))
    if pa.types.is_struct(kind):
        return pa.struct([plain_field(kind.field(i)) for i in range(kind.num_fields)])
    return kind


def plain_field(field):
    return pa.field(field.name, plain_type(field.type), nullable=field.nullable)


def plain(table):
    """The table cast to its plain types, with the same columns and values."""
    table = plain_uuids(table)
    return table.cast(pa.schema([plain_field(field) for field in table.schema]))


def row_difference(connection, source, target, columns="*", target_columns="*"):
    """How many rows differ between two Parquet files, counted in both directions
    by DuckDB. EXCEPT ALL keeps duplicates, so a repeated row counts. `columns`
    selects the source's columns for the comparison, as a SQL list, and
    `target_columns` the target's, so that both sides can be cast alike."""
    # With as many rows on both sides, one direction finds a difference if there is one.
    same_count, missing = connection.execute(
        f"SELECT (SELECT count(*) FROM read_parquet(?)) = (SELECT count(*) FROM read_parquet(?)), "
        f"(SELECT count(*) FROM (SELECT {columns} FROM read_parquet(?) EXCEPT ALL SELECT {target_columns} FROM read_parquet(?)))",
        [str(source), str(target), str(source), str(target)],
    ).fetchone()
    if same_count and missing == 0:
        return 0
    return connection.execute(
        f"SELECT count(*) FROM ((SELECT {columns} FROM read_parquet(?) EXCEPT ALL SELECT {target_columns} FROM read_parquet(?)) "
        f"UNION ALL (SELECT {target_columns} FROM read_parquet(?) EXCEPT ALL SELECT {columns} FROM read_parquet(?)))",
        [str(source), str(target), str(target), str(source)],
    ).fetchone()[0]
