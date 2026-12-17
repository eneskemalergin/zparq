"""Equality of Arrow data for the checks, down to the bits of each float.

PyArrow's equals counts -0.0 as 0.0 and a NaN in a nested column as different from itself, and its
casts fail on some nested arrays. So nested arrays are taken apart here, floats are compared as
integers of their width, and only leaves are cast.
"""

import pyarrow as pa
import pyarrow.compute as pc


def equal_values(expected, actual, schema=None):
    """Whether a table has the rows of `expected`, and the types of `schema`. Without one, the types may
    differ in what Parquet does not store."""
    if not (schema or plain_schema(expected.schema)).equals(actual.schema if schema else plain_schema(actual.schema), check_metadata=False):
        return False
    if expected.num_rows != actual.num_rows:
        return False
    return not any(difference(left.combine_chunks(), right.combine_chunks()) for left, right in zip(expected.columns, actual.columns, strict=True))


def difference(left, right, exact=False):
    """What differs between two arrays in any layout, or None. Children are taken by their place, and
    the types of leaves may differ in what Parquet does not store, unless they have to be exact."""
    kinds = left.type, right.type
    if exact and kinds[0] != kinds[1] and not any(map(pa.types.is_nested, kinds)):
        return f"type {kinds[0]}, not {kinds[1]}"
    left, right = plain_leaf(left), plain_leaf(right)
    kind = left.type
    if shape(kind) != shape(right.type) or kind.num_fields != right.type.num_fields or not pa.types.is_nested(kind) and kind != right.type:
        return f"type {kinds[0]}, not {kinds[1]}"
    if not left.is_null().equals(right.is_null()):
        return f"nulls of {kind}"
    if pa.types.is_struct(kind):
        pairs = zip(left.flatten(), right.flatten())
    elif pa.types.is_nested(kind):
        left, right = as_list(left), as_list(right)
        if not pc.list_value_length(left).cast(pa.int64()).equals(pc.list_value_length(right).cast(pa.int64())):
            return f"lengths of {kind}"
        pairs = [(pc.list_flatten(left), pc.list_flatten(right))]
    else:
        if pa.types.is_floating(kind):
            bits = {16: pa.uint16(), 32: pa.uint32(), 64: pa.uint64()}[kind.bit_width]
            left, right = left.view(bits), right.view(bits)
        return None if left.equals(right) else f"values of {kind}"
    return next(filter(None, (difference(*pair, exact) for pair in pairs)), None)


def shape(kind):
    return pa.types.is_struct(kind), pa.types.is_map(kind), pa.types.is_nested(kind)


def as_list(array):
    """A map as the list of its entries, since PyArrow flattens lists only."""
    if not pa.types.is_map(array.type):
        return array
    entries = pa.StructArray.from_arrays([array.keys, array.items], names=["key", "value"])
    return pa.ListArray.from_arrays(array.offsets, entries, mask=array.is_null() if array.null_count else None)


def plain_leaf(array):
    """An array that is not nested, in the type that Parquet stores. PyArrow reads a UUID as an extension type."""
    if isinstance(array, pa.ExtensionArray):
        array = array.storage
    if isinstance(array, pa.DictionaryArray):
        array = array.dictionary_decode()
    return array if pa.types.is_nested(array.type) else array.cast(plain_type(array.type))


def plain_type(kind):
    """The type that Parquet stores for `kind`. A file keeps large offsets, views, dictionaries, and
    names of time zones as metadata of Arrow alone, which zparq does not read."""
    if isinstance(kind, pa.BaseExtensionType):
        return kind.storage_type
    if pa.types.is_large_string(kind) or pa.types.is_string_view(kind):
        return pa.string()
    if pa.types.is_large_binary(kind) or pa.types.is_binary_view(kind):
        return pa.binary()
    if pa.types.is_dictionary(kind):
        return plain_type(kind.value_type)
    if pa.types.is_date64(kind):
        return pa.date32()
    if kind == pa.time32("s"):
        return pa.time32("ms")
    if pa.types.is_timestamp(kind):
        return pa.timestamp(kind.unit, tz=None if kind.tz is None else "UTC")
    if pa.types.is_list(kind) or pa.types.is_large_list(kind):
        return pa.list_(plain_field(kind.value_field))
    if pa.types.is_map(kind):
        return pa.map_(plain_type(kind.key_type), plain_field(kind.item_field))
    if pa.types.is_struct(kind):
        return pa.struct([plain_field(field) for field in kind])
    return kind


def plain_schema(schema):
    return pa.schema([plain_field(field) for field in schema])


def plain_field(field):
    return pa.field(field.name, plain_type(field.type), nullable=field.nullable)


def holds(kind, test):
    """Whether a type, or one inside of it, passes a test."""
    return test(kind) or any(holds(kind.field(i).type, test) for i in range(kind.num_fields))


def leaf_count(kind):
    """How many leaf columns a type has in Parquet."""
    return sum(leaf_count(kind.field(i).type) for i in range(kind.num_fields)) if pa.types.is_nested(kind) else 1
