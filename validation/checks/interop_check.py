"""Check primitive Arrow C Data exchange against PyArrow in both directions."""

import argparse
import ctypes as c
import gc
from pathlib import Path

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from equality import equal_array, equal_values


class Array(c.Structure):
    _fields_ = [(name, c.c_int64) for name in ("length", "null_count", "offset", "n_buffers", "n_children")] + [(name, c.c_void_p) for name in ("buffers", "children", "dictionary", "release", "private_data")]


class Schema(c.Structure):
    _fields_ = [(name, c.c_void_p) for name in ("format", "name", "metadata")] + [(name, c.c_int64) for name in ("flags", "n_children")] + [(name, c.c_void_p) for name in ("children", "dictionary", "release", "private_data")]


class Stream(c.Structure):
    _fields_ = [(name, c.c_void_p) for name in ("get_schema", "get_next", "get_last_error", "release", "private_data")]


def release(value):
    if value.release:
        c.CFUNCTYPE(None, c.c_void_p)(value.release)(c.addressof(value))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("library")
    args = parser.parse_args()
    library = c.CDLL(args.library)
    library.zparq_roundtrip.argtypes = [c.POINTER(Array), c.POINTER(Schema), c.POINTER(Array), c.POINTER(Schema)]
    library.zparq_roundtrip.restype = c.c_int
    library.zparq_write_array.argtypes = [c.POINTER(Array), c.POINTER(Schema), c.c_void_p, c.c_size_t, c.POINTER(c.c_size_t)]
    library.zparq_write_array.restype = c.c_int
    cases = [
        pa.array([1, None, -2, 3], pa.int32()),
        pa.array([-(1 << 63), None, (1 << 63) - 1, 0], pa.int64()),
        pa.array([0.5, None, -0.0, float("inf")], pa.float32()),
        pa.array([0.5, None, -0.0, float("inf")], pa.float64()),
        pa.array([True, None, False, True]),
        pa.array([b"abc", None, b"", b"xyz"], pa.binary()),
        pa.array([b"abcd", None, b"efgh", b"ijkl"], pa.binary(4)),
        pa.array([b"abc", None, b"", b"0123456789abcdefgh", b"x" * 30], pa.string_view()),
        pa.array([b"", None, b"0123456789abcdefgh", b"\x00\xff" * 9], pa.binary_view()),
    ]
    checked = 0
    for original in cases:
        for source in (original, original.slice(1, 2), original.slice(0, 0)):
            # A view imports as the plain BYTE_ARRAY it names, so its values are compared as binary.
            expected = source.cast(pa.binary()) if pa.types.is_string_view(source.type) or pa.types.is_binary_view(source.type) else source
            array, schema, output, output_schema = Array(), Schema(), Array(), Schema()
            source._export_to_c(c.addressof(array), c.addressof(schema))
            try:
                array.null_count = -1
                parquet = c.create_string_buffer(65_536)
                written = c.c_size_t()
                if library.zparq_write_array(c.byref(array), c.byref(schema), parquet, len(parquet), c.byref(written)):
                    raise AssertionError("Arrow input to native writer failed")
                readback = pq.read_table(pa.BufferReader(parquet.raw[:written.value]), page_checksum_verification=True).column(0).combine_chunks()
                if not equal_array(expected, readback):
                    raise AssertionError("independent native writer readback differs")
                if library.zparq_roundtrip(c.byref(array), c.byref(schema), c.byref(output), c.byref(output_schema)):
                    raise AssertionError(f"native import/export failed: {source.type}")
                release(array)
                release(schema)
                gc.collect()
                received = pa.Array._import_from_c(c.addressof(output), c.addressof(output_schema))
                if not equal_array(expected, received):
                    raise AssertionError((received, source))
                checked += 1
            finally:
                for value in (array, schema, output, output_schema):
                    release(value)
    print(f"PASS {checked} independent Arrow C Data exchanges and native writer readbacks")
    check_view_records(library)
    check_large_stream(library)
    library.zparq_open_reader.argtypes = [c.c_void_p, c.c_size_t]
    library.zparq_open_reader.restype = c.c_void_p
    library.zparq_close_reader.argtypes = [c.c_void_p]
    library.zparq_open_stream.argtypes = [c.c_void_p, c.c_size_t, c.POINTER(Stream)]
    payload = (Path(__file__).resolve().parents[2] / "tests/data/flat_plain.parquet").read_bytes()
    buffer = c.create_string_buffer(payload)
    reader = library.zparq_open_reader(buffer, len(payload))
    assert reader
    stream = Stream()
    assert library.zparq_open_stream(reader, 1, c.byref(stream)) == 0
    arrays, schemas = [], []
    try:
        for _ in range(2):
            array, schema = Array(), Schema()
            assert c.CFUNCTYPE(c.c_int, c.c_void_p, c.c_void_p)(stream.get_schema)(c.addressof(stream), c.addressof(schema)) == 0
            assert c.CFUNCTYPE(c.c_int, c.c_void_p, c.c_void_p)(stream.get_next)(c.addressof(stream), c.addressof(array)) == 0
            arrays.append(array)
            schemas.append(schema)
        release(stream)
        library.zparq_close_reader(reader)
        reader = None
        received = [pa.Array._import_from_c(c.addressof(a), c.addressof(s)).field(0).to_pylist() for a, s in zip(arrays, schemas)]
        assert received == [[1, -2, 3], [-4, 5, -6]], received
    finally:
        release(stream)
        if reader:
            library.zparq_close_reader(reader)
        for value in arrays + schemas:
            release(value)
    print("PASS Arrow stream arrays remain valid after stream and reader release")
    check_dictionary_stream(library)


def check_view_records(library):
    """Struct arrays whose children are string and binary views, imported by the
    record writer, read back by PyArrow with the values of the plain columns."""
    library.zparq_write_records.argtypes = [c.POINTER(Array), c.POINTER(Schema), c.c_void_p, c.c_size_t, c.POINTER(c.c_size_t)]
    library.zparq_write_records.restype = c.c_int
    texts = ["abc", None, "", "0123456789abcdefgh", "\u00e9" * 9]
    blobs = [b"", b"0123456789abcdefgh", None, b"\x00\xff" * 9, b"tail"]
    root = pa.StructArray.from_arrays([pa.array(texts, pa.string_view()), pa.array(blobs, pa.binary_view())], names=["text", "blob"])
    plain = pa.table({"text": pa.array(texts, pa.string()), "blob": pa.array(blobs, pa.binary())})
    checked = 0
    for source, expected in ((root, plain), (root.slice(1, 3), plain.slice(1, 3))):
        array, schema = Array(), Schema()
        source._export_to_c(c.addressof(array), c.addressof(schema))
        try:
            parquet = c.create_string_buffer(65_536)
            written = c.c_size_t()
            if library.zparq_write_records(c.byref(array), c.byref(schema), parquet, len(parquet), c.byref(written)):
                raise AssertionError("view records to the record writer failed")
            readback = pq.read_table(pa.BufferReader(parquet.raw[:written.value]), page_checksum_verification=True)
            if not equal_values(expected, readback):
                raise AssertionError(("view records readback differs", readback.to_pylist(), expected.to_pylist()))
            checked += 1
        finally:
            release(array)
            release(schema)
    print(f"PASS {checked} struct arrays of string and binary views written by the record writer")


def check_large_stream(library):
    """Streams of 64-bit offsets, for a string column and a list column: PyArrow
    reads the large types with the values of the plain column, and DuckDB the values."""
    library.zparq_open_reader.argtypes = [c.c_void_p, c.c_size_t]
    library.zparq_open_reader.restype = c.c_void_p
    library.zparq_close_reader.argtypes = [c.c_void_p]
    library.zparq_open_large_stream.argtypes = [c.c_void_p, c.c_size_t, c.POINTER(Stream)]
    library.zparq_open_large_stream.restype = c.c_int
    cases = [
        (Path(__file__).resolve().parents[2] / "tests/data/dictionary_fallback.parquet", 0, pa.large_string()),
        (Path(__file__).resolve().parents[2] / "tests/data/nested.parquet", 0, pa.large_list(pa.int32())),
    ]
    for path, column, expected_type in cases:
        payload = path.read_bytes()
        plain = pq.read_table(path).column(column)
        expected = plain.cast(expected_type).to_pylist()
        for consumer in ("pyarrow", "duckdb"):
            buffer = c.create_string_buffer(payload)
            reader = library.zparq_open_reader(buffer, len(payload))
            assert reader
            stream = Stream()
            records = None
            try:
                assert library.zparq_open_large_stream(reader, column, c.byref(stream)) == 0
                records = pa.RecordBatchReader._import_from_c(c.addressof(stream))
                if consumer == "pyarrow":
                    table = records.read_all()
                    values_column = table.column(0)
                    assert values_column.type == expected_type, values_column.type
                    values = values_column.to_pylist()
                else:
                    connection = duckdb.connect()
                    connection.execute("SET threads=1")
                    values = [row[0] for row in connection.from_arrow(records).fetchall()]
                    connection.close()
                if values != expected:
                    raise AssertionError(f"large stream of {path.name} read by {consumer} differs from the plain column")
            finally:
                records = None
                gc.collect()
                release(stream)
                library.zparq_close_reader(reader)
    print("PASS large-offset streams of a string and a list column read by PyArrow and DuckDB, equal to the plain columns")


def check_dictionary_stream(library):
    """A stream of dictionary arrays read by PyArrow and by DuckDB: every array
    validates, and the values equal the plain read of the same column."""
    path = Path(__file__).resolve().parents[2] / "tests/data/dictionary_fallback.parquet"
    payload = path.read_bytes()
    expected = pq.read_table(path).column("url").to_pylist()
    library.zparq_open_dictionary_stream.argtypes = [c.c_void_p, c.c_size_t, c.POINTER(Stream)]
    for consumer in ("pyarrow", "duckdb"):
        buffer = c.create_string_buffer(payload)
        reader = library.zparq_open_reader(buffer, len(payload))
        assert reader
        stream = Stream()
        records = None
        try:
            assert library.zparq_open_dictionary_stream(reader, 0, c.byref(stream)) == 0
            records = pa.RecordBatchReader._import_from_c(c.addressof(stream))
            if consumer == "pyarrow":
                table = records.read_all()
                column = table.column("url")
                assert pa.types.is_dictionary(column.type) and column.type.value_type == pa.string(), column.type
                for chunk in column.chunks:
                    chunk.validate(full=True)
                values = [value for chunk in column.chunks for value in chunk.dictionary_decode().to_pylist()]
            else:
                connection = duckdb.connect()
                connection.execute("SET threads=1")
                values = [row[0] for row in connection.from_arrow(records).fetchall()]
                connection.close()
            if values != expected:
                raise AssertionError(f"dictionary stream read by {consumer} differs from the plain column")
        finally:
            # The consumer's stream must be released before the reader it borrows.
            records = None
            gc.collect()
            release(stream)
            library.zparq_close_reader(reader)
    print(f"PASS dictionary stream of {len(expected)} rows read by PyArrow and DuckDB, equal to the plain column")
    check_view_stream(library)


def check_view_stream(library):
    """A stream of utf-8 view arrays read by PyArrow and by DuckDB: every array
    validates, and the values equal the plain read of the same column."""
    path = Path(__file__).resolve().parents[2] / "tests/data/dictionary_fallback.parquet"
    payload = path.read_bytes()
    expected = pq.read_table(path).column("url").to_pylist()
    library.zparq_open_view_stream.argtypes = [c.c_void_p, c.c_size_t, c.POINTER(Stream)]
    for consumer in ("pyarrow", "duckdb"):
        buffer = c.create_string_buffer(payload)
        reader = library.zparq_open_reader(buffer, len(payload))
        assert reader
        stream = Stream()
        records = None
        try:
            assert library.zparq_open_view_stream(reader, 0, c.byref(stream)) == 0
            records = pa.RecordBatchReader._import_from_c(c.addressof(stream))
            if consumer == "pyarrow":
                table = records.read_all()
                column = table.column("url")
                assert column.type == pa.string_view(), column.type
                for chunk in column.chunks:
                    chunk.validate(full=True)
                values = column.to_pylist()
            else:
                connection = duckdb.connect()
                connection.execute("SET threads=1")
                values = [row[0] for row in connection.from_arrow(records).fetchall()]
                connection.close()
            if values != expected:
                raise AssertionError(f"view stream read by {consumer} differs from the plain column")
        finally:
            # The consumer's stream must be released before the reader it borrows.
            records = None
            gc.collect()
            release(stream)
            library.zparq_close_reader(reader)
    print(f"PASS view stream of {len(expected)} rows read by PyArrow and DuckDB, equal to the plain column")
    check_file_stream(library)


def check_file_stream(library):
    """A stream opened from a path by positional reads, over two selected fields
    in a non-file order and across two row groups: PyArrow, DuckDB, and Polars
    read the same rows as the plain read, and a missing path fails."""
    path = Path(__file__).resolve().parents[2] / "tests/data/dictionary_fallback.parquet"
    names = ["n", "url"]
    expected = pq.read_table(path, columns=names)
    rows = list(zip(expected.column("n").to_pylist(), expected.column("url").to_pylist()))
    fields = (c.c_size_t * 2)(3, 0)
    library.zparq_open_file_stream.argtypes = [c.c_char_p, c.POINTER(c.c_size_t), c.c_size_t, c.POINTER(Stream)]
    library.zparq_open_file_stream.restype = c.c_int
    missing = Stream()
    assert library.zparq_open_file_stream(str(path.with_name("missing.parquet")).encode(), fields, 2, c.byref(missing)) != 0
    for consumer in ("pyarrow", "duckdb", "polars"):
        stream = Stream()
        records = None
        try:
            assert library.zparq_open_file_stream(str(path).encode(), fields, 2, c.byref(stream)) == 0
            records = pa.RecordBatchReader._import_from_c(c.addressof(stream))
            if consumer == "pyarrow":
                table = records.read_all()
                assert table.column_names == names, table.column_names
                for chunk in table.column("url").chunks:
                    chunk.validate(full=True)
                read = list(zip(table.column("n").to_pylist(), table.column("url").to_pylist()))
            elif consumer == "duckdb":
                connection = duckdb.connect()
                connection.execute("SET threads=1")
                read = [tuple(row) for row in connection.from_arrow(records).fetchall()]
                connection.close()
            else:
                frame = pl.scan_arrow_c_stream(records).collect()
                assert frame.columns == names, frame.columns
                read = list(zip(frame.get_column("n").to_list(), frame.get_column("url").to_list()))
            if read != rows:
                raise AssertionError(f"file stream read by {consumer} differs from the plain read")
        finally:
            records = None
            gc.collect()
            release(stream)
    print(f"PASS file stream of {len(rows)} rows over two fields read by PyArrow, DuckDB, and Polars, equal to the plain read")


if __name__ == "__main__":
    main()
