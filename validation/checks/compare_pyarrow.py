"""Compare physical values, null positions, and nested levels with PyArrow.

Requires PyArrow. The dump program and input files are explicit arguments;
this command does not download data or run as part of the Zig test suite.
"""

import argparse
import json
from pathlib import Path
import struct
import uuid

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from dumps import capture, read_record, streamed

PHYSICAL_TYPES = ["BOOLEAN", "INT32", "INT64", "INT96", "FLOAT", "DOUBLE", "BYTE_ARRAY", "FIXED_LEN_BYTE_ARRAY"]


def unscaled_decimal(value, scale):
    sign, digits, exponent = value.as_tuple()
    coefficient = 0
    for digit in digits:
        coefficient = coefficient * 10 + digit
    power = exponent + scale
    if power >= 0:
        coefficient *= 10 ** power
    else:
        coefficient, remainder = divmod(coefficient, 10 ** -power)
        if remainder:
            raise ValueError("decimal does not fit its declared scale")
    return -coefficient if sign else coefficient


def leaves(array):
    if pa.types.is_dictionary(array.type):
        yield from leaves(array.dictionary_decode())
    elif isinstance(array, pa.ExtensionArray):
        yield from leaves(array.storage)
    elif pa.types.is_struct(array.type):
        for child in array.flatten():
            yield from leaves(child)
    elif pa.types.is_list(array.type) or pa.types.is_large_list(array.type):
        yield from leaves(pc.list_flatten(array))
    elif pa.types.is_map(array.type):
        yield from leaves(array.keys)
        yield from leaves(array.items)
    else:
        yield array


def physical_values(array, column, spaced=False):
    physical = column.physical_type
    typ = array.type
    for index, scalar in enumerate(array):
        if not scalar.is_valid:
            if spaced:
                yield None
            continue
        if physical == "BOOLEAN":
            yield str(int(scalar.as_py()))
        elif physical in ("INT32", "INT64"):
            width = 4 if physical == "INT32" else 8
            if pa.types.is_temporal(typ):
                number = scalar.cast(pa.int32() if width == 4 else pa.int64()).as_py()
            elif pa.types.is_decimal(typ):
                number = unscaled_decimal(scalar.as_py(), typ.scale)
            else:
                number = scalar.as_py()
            yield (int(number) % (1 << (width * 8))).to_bytes(width, "little").hex()
        elif physical in ("FLOAT", "DOUBLE"):
            width = 4 if physical == "FLOAT" else 8
            start = (array.offset + index) * width
            yield memoryview(array.buffers()[1])[start:start + width].hex()
        elif physical == "INT96":
            yield str(scalar.cast(pa.timestamp("ns")).value % (1 << 64))
        elif pa.types.is_decimal(typ) and physical == "BYTE_ARRAY":
            # The format does not fix the width of a byte-array decimal, so
            # both sides compare its unscaled integer (see wire_value).
            yield str(unscaled_decimal(scalar.as_py(), typ.scale))
        elif pa.types.is_decimal(typ):
            yield unscaled_decimal(scalar.as_py(), typ.scale).to_bytes(column.length, "big", signed=True).hex()
        elif pa.types.is_float16(typ):
            start = (array.offset + index) * 2
            yield memoryview(array.buffers()[1])[start:start + 2].hex()
        elif pa.types.is_string(typ) or pa.types.is_large_string(typ):
            # The stored bytes, so a damaged value that is not UTF-8 still compares.
            yield scalar.as_buffer().to_pybytes().hex()
        else:
            value = scalar.as_py()
            if isinstance(value, uuid.UUID):
                value = value.bytes
            yield (value.encode("utf-8") if isinstance(value, str) else value).hex()


def byte_array_decimal(column):
    logical = getattr(column, "logical_type", None)
    return column.physical_type == "BYTE_ARRAY" and getattr(logical, "type", None) == "DECIMAL"


def int96_nanoseconds(value):
    """A dumped INT96 value as Arrow C++ reads it: nanoseconds since the Unix
    epoch, modulo 2**64. Arrow C++ computes the count in 64-bit arithmetic, so
    a day outside about 1677 to 2262 wraps; comparing modulo 2**64 checks the
    stored bytes against what PyArrow returns for every value. Julian day 0
    reads as 0 whatever its nanoseconds, as Arrow C++ reads it."""
    raw = bytes.fromhex(value)
    nanos, days = struct.unpack("<QI", raw)
    if days == 0:
        return "0"
    return str(((days - 2_440_588) * 86_400_000_000_000 + nanos) % (1 << 64))


def wire_value(column, value):
    """A dumped value in the form physical_values yields. A byte-array decimal
    is read as one signed integer, so every stored width of a value matches;
    an INT96 value as its nanosecond count (see int96_nanoseconds)."""
    if value is None:
        return value
    if column.physical_type == "INT96":
        return int96_nanoseconds(value)
    if not byte_array_decimal(column):
        return value
    return str(int.from_bytes(bytes.fromhex(value), "big", signed=True))


def wire_values(column, values):
    """wire_value for each dumped value of a column, deciding the column's type once."""
    if column.physical_type != "INT96" and not byte_array_decimal(column):
        return values
    return [wire_value(column, value) for value in values]


def expected_leaves(table, parquet_schema, first=0):
    """Derive leaf levels from Arrow parent validity and container offsets.
    The table's first leaf is leaf FIRST of the file's schema."""
    output = []

    def shape(field, definition=0, repetition=0, element=0):
        definition += int(field.nullable)
        typ = field.type
        if pa.types.is_struct(typ):
            children = [shape(child, definition, repetition, element) for child in typ]
        elif pa.types.is_list(typ) or pa.types.is_large_list(typ):
            children = [shape(typ.value_field, definition + 1, repetition + 1, definition + 1)]
        elif pa.types.is_map(typ):
            children = [shape(child, definition + 1, repetition + 1, definition + 1) for child in (typ.key_field, typ.item_field)]
        else:
            index = len(output)
            column = parquet_schema.column(first + index)
            if (definition, repetition) != (column.max_definition_level, column.max_repetition_level):
                raise ValueError("Arrow schema does not reproduce this legacy leaf's levels")
            entry = {"values": [], "definitions": [], "repetitions": [], "element": element, "max_def": definition, "max_rep": repetition, "column": column}
            output.append(entry)
            return field, definition, repetition, entry, []
        return field, definition, repetition, None, children

    def absent(node, definition, repetition):
        entry = node[3]
        if entry is not None:
            entry["definitions"].append(definition)
            entry["repetitions"].append(repetition)
            if definition >= entry["element"]:
                entry["values"].append(None)
        else:
            for child in node[4]:
                absent(child, definition, repetition)

    def visit(node, array, index, repetition):
        field, definition, depth, entry, children = node
        if not array[index].is_valid:
            if not field.nullable:
                raise ValueError("null in required reference field")
            absent(node, definition - 1, repetition)
            return
        if entry is not None:
            entry["definitions"].append(definition)
            entry["repetitions"].append(repetition)
            # Every visit of a leaf indexes the same array, so the leaf's values are
            # converted once, as a whole array, and each visit reads its position.
            if entry.get("converted") is None:
                entry["converted"] = list(physical_values(array, entry["column"], spaced=True))
            entry["values"].append(entry["converted"][index])
        elif pa.types.is_struct(field.type):
            for child_index, child in enumerate(children):
                visit(child, array.field(child_index), index, repetition)
        else:
            start, end = array.offsets[index].as_py(), array.offsets[index + 1].as_py()
            if start == end:
                absent(node, definition, repetition)
            else:
                arrays = (array.keys, array.items) if pa.types.is_map(field.type) else (array.values,)
                for item in range(start, end):
                    for child, values in zip(children, arrays, strict=True):
                        visit(child, values, item, repetition if item == start else depth + 1)

    for field, column in zip(table.schema, table.columns, strict=True):
        node = shape(field)
        array = column.combine_chunks()
        for row in range(len(array)):
            visit(node, array, row, 0)
    return output


def validate_block(record, offset, expected, column):
    if record.get("offset") != offset:
        raise ValueError("missing, duplicate, or reordered batch")
    if ".".join(record.get("path", [])) != column.path:
        raise ValueError("column path differs")
    if record.get("physical") != PHYSICAL_TYPES.index(column.physical_type):
        raise ValueError("physical type differs")
    values = record.get("values")
    if not isinstance(values, list) or not values:
        raise ValueError("empty or missing batch values")
    sentinel = object()
    for value in values:
        want = next(expected, sentinel)
        value = wire_value(column, value)
        if want is sentinel or value != want:
            raise ValueError(f"value or null position differs at row {offset}")
        offset += 1
    return offset


def validate_column(record, leaf, rows, dense=False):
    """Checks one whole-column record. A dense record holds one value per
    present value, so the reference's null slots are left out of it."""
    if record.get("physical") != PHYSICAL_TYPES.index(leaf["column"].physical_type):
        raise ValueError("physical type differs")
    values = [value for value in leaf["values"] if value is not None] if dense else leaf["values"]
    if record["rows"] != rows or wire_values(leaf["column"], record["values"]) != values:
        raise ValueError("values, null positions, or row count differ")
    definitions = leaf["definitions"] if leaf["max_def"] > 1 or leaf["max_rep"] else None
    repetitions = leaf["repetitions"] if leaf["max_rep"] else None
    if record["definition_levels"] != definitions or record["repetition_levels"] != repetitions:
        raise ValueError("nested structure or parent validity differs")
    if record["entries"] != len(leaf["definitions"]) or record["nulls"] != sum(value != leaf["max_def"] for value in leaf["definitions"]):
        raise ValueError("level-entry or null count differs")


def compare_stream(path, args, reference):
    checks = skipped = 0
    for source in ("buffer", "file"):
        with streamed([args.dump, path, source, "stream"], args.timeout) as process:
            for group in range(reference.num_row_groups):
                for index in range(reference.metadata.num_columns):
                    column = reference.schema.column(index)
                    expected = None
                    offset = 0
                    while True:
                        record = read_record(process)
                        if (record.get("group"), record.get("column")) != (group, index):
                            raise ValueError("missing, duplicate, or reordered column")
                        if "error" in record:
                            if args.allow_unsupported and record["error"].startswith("Unsupported"):
                                skipped += 1
                                break
                            raise ValueError(record["error"])
                        if "end" in record:
                            if record["end"] != offset or offset != reference.metadata.row_group(group).num_rows:
                                raise ValueError("dropped rows or premature end")
                            if expected is not None and next(expected, None) is not None:
                                raise ValueError("reference has remaining rows")
                            checks += 1
                            break
                        if expected is None:
                            if column.max_repetition_level:
                                raise ValueError("repeated column requires level comparison")
                            def values():
                                for batch in reference.iter_batches(batch_size=4096, row_groups=[group], columns=[column.path], use_threads=False):
                                    arrays = list(leaves(batch.column(0)))
                                    if len(arrays) != 1:
                                        raise ValueError("ambiguous projected leaf")
                                    yield from physical_values(arrays[0], column, spaced=True)
                            expected = values()
                        offset = validate_block(record, offset, expected, column)
            if process.stdout.read(1):
                raise ValueError("unexpected trailing dump output")
            if process.wait() != 0:
                raise ValueError("dump failed or timed out")
    return checks, skipped


def record_mode(args):
    """The dump mode of the default reader: its batch size, when one is set."""
    return "record" if args.record_rows is None else f"record:{args.record_rows}"


def compare(path, args):
    reference = pq.ParquetFile(path, page_checksum_verification=True)
    if args.stream:
        return compare_stream(path, args, reference)
    if args.rows:
        return compare_rows(path, args, reference)
    levels = {}
    rows = {}
    for group in range(reference.num_row_groups):
        table = reference.read_row_group(group)
        rows[group] = table.num_rows
        for index, leaf in enumerate(expected_leaves(table, reference.schema)):
            levels[group, index] = leaf

    checks = skipped = 0
    layouts = (("spaced", "dense") if not args.record else (record_mode(args),))
    for source in ("buffer", "file"):
        for layout in layouts:
            result = capture([args.dump, path, source, layout], args.timeout, check=True)
            seen = set()
            for line in result.stdout.decode().splitlines():
                column = json.loads(line)
                key = column["group"], column["column"]
                if key in seen or key not in levels:
                    raise ValueError(f"unexpected or duplicate column {key}")
                seen.add(key)
                if "error" in column:
                    if args.allow_unsupported and column["error"].startswith("Unsupported"):
                        skipped += 1
                        continue
                    raise ValueError(f"{source} {layout} column {key}: {column['error']}")
                leaf = levels[key]
                validate_column(column, leaf, rows[key[0]], dense=layout == "dense")
                checks += 1
            if seen != set(levels):
                raise ValueError(f"{source} {layout}: missing columns")
    return checks, skipped


def compare_rows(path, args, reference):
    checks = 0
    for source in ("buffer", "file"):
        with streamed([args.dump, path, source, "rows"], args.timeout) as process:
            for group in range(reference.num_row_groups):
                table = reference.read_row_group(group)
                for column, leaf in enumerate(expected_leaves(table, reference.schema)):
                    entry = slot = 0
                    for row in range(table.num_rows):
                        record = read_record(process)
                        if (record.get("group"), record.get("column"), record.get("row")) != (group, column, row):
                            raise ValueError("missing, duplicate, or reordered root record")
                        end = entry + 1
                        if leaf["max_rep"]:
                            while end < len(leaf["repetitions"]) and leaf["repetitions"][end] != 0:
                                end += 1
                        definitions = leaf["definitions"][entry:end]
                        count = sum(level >= leaf["element"] for level in definitions)
                        expected = {**leaf, "definitions": definitions, "repetitions": leaf["repetitions"][entry:end], "values": leaf["values"][slot:slot + count]}
                        validate_column(record, expected, 1)
                        if ".".join(record.get("path", [])) != reference.schema.column(column).path:
                            raise ValueError("column path differs")
                        entry, slot = end, slot + count
                        checks += 1
                    last = read_record(process)
                    if last != {"group": group, "column": column, "end": table.num_rows}:
                        raise ValueError("missing or incorrect record end")
                    if entry != len(leaf["definitions"]) or slot != len(leaf["values"]):
                        raise ValueError("reference entries remain")
            if process.stdout.read(1) or process.wait() != 0:
                raise ValueError("unexpected output or dump failure")
    return checks, 0


def exit_status(checks, skipped, failures):
    """0 when checked columns all match; 1 on a failure; 3 (incomplete) when no column was checked."""
    if failures:
        return 1
    if checks == 0:
        return 3
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dump", required=True, type=Path)
    parser.add_argument("--allow-unsupported", action="store_true")
    parser.add_argument("--stream", action="store_true", help="compare bounded flat-leaf batches, including null positions")
    parser.add_argument("--rows", action="store_true", help="compare complete root records and nested levels, one record per batch")
    parser.add_argument("--record", action="store_true", help="compare whole columns read through RecordBatchReader, the default reader")
    parser.add_argument("--record-rows", type=int, help="with --record, at most this many root records per batch")
    parser.add_argument("--timeout", type=float, default=30)
    parser.add_argument("paths", nargs="+", type=Path)
    args = parser.parse_args()
    if sum([args.stream, args.rows, args.record]) > 1:
        parser.error("--stream, --rows, and --record are mutually exclusive")
    if args.record_rows is not None and not args.record:
        parser.error("--record-rows needs --record")
    args.dump = args.dump.resolve()
    if not args.dump.is_file():
        parser.error(f"dump executable does not exist: {args.dump}")
    paths = sorted({p for given in args.paths for p in (given.rglob("*.parquet") if given.is_dir() else [given])})
    if not paths:
        parser.error("no Parquet files selected")
    checks = skipped = failures = 0
    for path in paths:
        try:
            count, skip = compare(path, args)
            checks += count
            skipped += skip
            print(f"{'SKIP' if skip else 'PASS'} {path}: {count} checked, {skip} skipped")
        except Exception as error:
            failures += 1
            print(f"FAIL {path}: {error}")
    print(f"checks={checks} skipped={skipped} failures={failures}")
    if not failures and not checks:
        print(f"INCOMPLETE no column was checked ({skipped} skipped)")
    raise SystemExit(exit_status(checks, skipped, failures))


if __name__ == "__main__":
    main()
