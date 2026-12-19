"""The values that PyArrow reads, in the forms that a file has for them.

`Values` are those of one leaf: the keys that order them, and the bytes of PLAIN. `leaves`
takes nested columns apart into the levels and the values of a dump's lines (dumps.py), without
any help of zparq, so that both can be compared.
"""

import decimal
import struct

import pyarrow as pa

from equality import plain_type

PHYSICAL = ("BOOLEAN", "INT32", "INT64", "INT96", "FLOAT", "DOUBLE", "BYTE_ARRAY", "FIXED_LEN_BYTE_ARRAY")
BOOLEAN, INT32, INT64, INT96, FLOAT, DOUBLE, BYTE_ARRAY, FIXED = range(8)
EXACT = decimal.Context(prec=100)


class Values:
    """A leaf as the keys that order its values, and None for each null."""

    def __init__(self, column, physical, length):
        if isinstance(column, pa.ChunkedArray):
            column = column.combine_chunks()
        kind = column.type
        if isinstance(kind, pa.BaseExtensionType):
            column, kind = column.storage, kind.storage_type
        self.total = pa.types.is_floating(kind)
        self.cut = physical == BYTE_ARRAY and not pa.types.is_decimal(kind)
        self.text = pa.types.is_string(kind)
        self.big = pa.types.is_decimal(kind) and physical in (BYTE_ARRAY, FIXED)
        self.unordered = physical == INT96 or pa.types.is_null(kind)
        self.width = {BOOLEAN: 1, INT32: 4, FLOAT: 4, INT64: 8, DOUBLE: 8}.get(physical, length)
        if self.total:
            sign = 1 << kind.bit_width - 1
            self.infinity = sign | {16: 0x7C00, 32: 0x7F800000, 64: 0x7FF0000000000000}[kind.bit_width]
            bits = column.view({16: pa.uint16(), 32: pa.uint32(), 64: pa.uint64()}[kind.bit_width]).to_pylist()
            self.sign = sign
            self.keys = [value if value is None else 2 * sign - 1 - value if value & sign else value | sign for value in bits]
        elif pa.types.is_temporal(kind):
            self.keys = column.view(pa.int32() if kind.bit_width == 32 else pa.int64()).to_pylist()
        elif pa.types.is_decimal(kind):
            self.keys = [value if value is None else int(value.scaleb(kind.scale, EXACT)) for value in column.to_pylist()]
        else:
            if self.text:
                column = column.view(pa.binary())
            elif pa.types.is_large_string(kind) or pa.types.is_string_view(kind):
                column = column.cast(pa.large_string()).view(pa.large_binary())
            self.keys = column.to_pylist()

    def plain(self, key):
        if isinstance(key, bytes):
            return key
        if self.total:
            return (key ^ self.sign if key & self.sign else 2 * self.sign - 1 - key).to_bytes(self.sign.bit_length() // 8, "little")
        return int(key).to_bytes(self.width, "big" if self.big else "little", signed=key < 0)


def leaves(table, schema, first=0, fields=None):
    """The leaves of a table as the objects of a dump, but for a path that is one text. The first
    one is leaf `first` of the file's schema. `fields` are those of the file, when the table has the
    types that it was written from."""
    found = []
    for field, column in zip(fields or table.schema, table.columns, strict=True):
        rows = [(row, 0, 0) for row in range(table.num_rows)]
        for array, entries, definition, repetition in shred(field, column.combine_chunks(), rows, 0, 0):
            column = schema.column(first + len(found))
            if (definition, repetition) != (column.max_definition_level, column.max_repetition_level):
                raise ValueError("the types of PyArrow do not have the levels of the file")
            texts = dumped(array, column)
            found.append({
                "path": column.path, "max_definition_level": definition, "max_repetition_level": repetition,
                "values": [texts[index] for index, _, _ in entries if index is not None], "physical": PHYSICAL.index(column.physical_type), "rows": table.num_rows,
                "definition_levels": [level for _, level, _ in entries] if definition else [], "repetition_levels": [level for _, _, level in entries] if repetition else [],
            })
    return found


def alone(file, group, number):
    """The leaf `number` of a row group, read without the others."""
    column = file.read_row_group(group, columns=[file.schema.column(number).path])
    return leaves(column, file.schema, number, one_leaf(pa.field("", pa.struct(list(file.schema_arrow))), number).type)[0]


def one_leaf(field, number):
    """The field with its leaf `number` alone. PyArrow makes a list of a map that it reads so, and
    forgets which elements are never null, so the nulls are those of the whole field."""
    kind = plain_type(field.type)
    if pa.types.is_map(kind):
        kind = pa.list_(pa.field("entries", pa.struct([kind.key_field, kind.item_field]), nullable=False))
    if pa.types.is_struct(kind):
        children = [child for child in kind for _ in range(leaf_count(child.type))]
        return field.with_type(pa.struct([one_leaf(children[number], number - children.index(children[number]))]))
    if pa.types.is_nested(kind):
        return field.with_type(pa.list_(one_leaf(kind.value_field, number), kind.list_size if pa.types.is_fixed_size_list(kind) else -1))
    return field


def leaf_count(kind):
    kind = plain_type(kind)
    return sum(leaf_count(kind.field(number).type) for number in range(kind.num_fields)) if pa.types.is_nested(kind) else 1


def shred(field, array, entries, definition, repetition):
    """Each leaf below a field: its array, its entries, and its highest levels. An entry is a place
    in the array, or None below a null or an empty list, with its two levels."""
    if isinstance(array, pa.DictionaryArray):
        array = array.dictionary_decode()
    kind = plain_type(field.type)
    if field.nullable:
        there = array.is_valid().to_pylist()
        entries = [(index if index is not None and there[index] else None, level + (index is not None and there[index]), repeated) for index, level, repeated in entries]
        definition += 1
    if pa.types.is_struct(kind):
        for number in range(kind.num_fields):
            yield from shred(kind.field(number), array.field(number), entries, definition, repetition)
    elif pa.types.is_nested(kind):
        size = kind.list_size if pa.types.is_fixed_size_list(kind) else None
        ends = range(array.offset * size, (array.offset + len(array) + 1) * size, size) if size else array.offsets.to_pylist()
        inner = []
        for index, level, repeated in entries:
            if index is None or ends[index] == ends[index + 1]:
                inner.append((None, level, repeated))
            else:
                inner += [(item, level + 1, repeated if item == ends[index] else repetition + 1) for item in range(ends[index], ends[index + 1])]
        children = ((kind.key_field, array.keys), (kind.item_field, array.items)) if pa.types.is_map(kind) else ((kind.value_field, array.values),)
        for child, values in children:
            yield from shred(child, values, inner, definition + 1, repetition + 1)
    else:
        yield array if isinstance(array, pa.ExtensionArray) else array.cast(kind), entries, definition, repetition


def dumped(array, column):
    """The values of a leaf as a dump prints them. An INT96 and a decimal of any width are numbers, as `comparable` makes them."""
    physical = PHYSICAL.index(column.physical_type)
    values = Values(array, physical, column.length)
    if physical == INT96:
        text = lambda key: str(key % (1 << 64))
    elif physical == BOOLEAN or physical == BYTE_ARRAY and column.logical_type.type == "DECIMAL":
        text = lambda key: str(int(key))
    else:
        text = lambda key: values.plain(key).hex()
    return [None if key is None else text(key) for key in values.keys]


def comparable(record, column):
    """A column of a dump, to be compared with one of `leaves`."""
    number = int96 if column.physical_type == "INT96" else (lambda raw: int.from_bytes(raw, "big", signed=True)) if column.physical_type == "BYTE_ARRAY" and column.logical_type.type == "DECIMAL" else None
    values = [str(number(bytes.fromhex(value))) for value in record["values"]] if number else record["values"]
    return {**{name: value for name, value in record.items() if name not in ("group", "column")}, "path": ".".join(record["path"]), "values": values}


def int96(raw):
    """The nanoseconds since the Unix epoch that Arrow C++ makes of an INT96. It counts in 64 bits, so
    a day outside of about 1677 to 2262 wraps, and takes Julian day 0 as 0."""
    nanoseconds, days = struct.unpack("<QI", raw)
    return ((days - 2_440_588) * 86_400_000_000_000 + nanoseconds) % (1 << 64) if days else 0
