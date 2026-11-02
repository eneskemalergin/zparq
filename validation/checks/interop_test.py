"""Check primitive Arrow C Data exchange against PyArrow in both directions."""

import argparse
import ctypes as c
import gc
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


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
    library.zarrow_roundtrip.argtypes = [c.POINTER(Array), c.POINTER(Schema), c.POINTER(Array), c.POINTER(Schema)]
    library.zarrow_roundtrip.restype = c.c_int
    library.zarrow_write_array.argtypes = [c.POINTER(Array), c.POINTER(Schema), c.c_void_p, c.c_size_t, c.POINTER(c.c_size_t)]
    library.zarrow_write_array.restype = c.c_int
    cases = [
        pa.array([1, None, -2, 3], pa.int32()),
        pa.array([-(1 << 63), None, (1 << 63) - 1, 0], pa.int64()),
        pa.array([0.5, None, -0.0, float("inf")], pa.float32()),
        pa.array([0.5, None, -0.0, float("inf")], pa.float64()),
        pa.array([True, None, False, True]),
        pa.array([b"abc", None, b"", b"xyz"], pa.binary()),
        pa.array([b"abcd", None, b"efgh", b"ijkl"], pa.binary(4)),
    ]
    checked = 0
    for original in cases:
        for source in (original, original.slice(1, 2), original.slice(0, 0)):
            array, schema, output, output_schema = Array(), Schema(), Array(), Schema()
            source._export_to_c(c.addressof(array), c.addressof(schema))
            try:
                array.null_count = -1
                parquet = c.create_string_buffer(65_536)
                written = c.c_size_t()
                if library.zarrow_write_array(c.byref(array), c.byref(schema), parquet, len(parquet), c.byref(written)):
                    raise AssertionError("Arrow input to native writer failed")
                readback = pq.read_table(pa.BufferReader(parquet.raw[:written.value]), page_checksum_verification=True).column(0).combine_chunks()
                if not readback.equals(source):
                    raise AssertionError("independent native writer readback differs")
                if library.zarrow_roundtrip(c.byref(array), c.byref(schema), c.byref(output), c.byref(output_schema)):
                    raise AssertionError(f"native import/export failed: {source.type}")
                release(array)
                release(schema)
                gc.collect()
                received = pa.Array._import_from_c(c.addressof(output), c.addressof(output_schema))
                if not received.equals(source):
                    raise AssertionError((received, source))
                checked += 1
            finally:
                for value in (array, schema, output, output_schema):
                    release(value)
    print(f"PASS {checked} independent Arrow C Data exchanges and native writer readbacks")
    library.zarrow_open_reader.argtypes = [c.c_void_p, c.c_size_t]
    library.zarrow_open_reader.restype = c.c_void_p
    library.zarrow_close_reader.argtypes = [c.c_void_p]
    library.zarrow_open_stream.argtypes = [c.c_void_p, c.c_size_t, c.POINTER(Stream)]
    payload = (Path(__file__).resolve().parents[2] / "tests/data/flat_plain.parquet").read_bytes()
    buffer = c.create_string_buffer(payload)
    reader = library.zarrow_open_reader(buffer, len(payload))
    assert reader
    stream = Stream()
    assert library.zarrow_open_stream(reader, 1, c.byref(stream)) == 0
    arrays, schemas = [], []
    try:
        for _ in range(2):
            array, schema = Array(), Schema()
            assert c.CFUNCTYPE(c.c_int, c.c_void_p, c.c_void_p)(stream.get_schema)(c.addressof(stream), c.addressof(schema)) == 0
            assert c.CFUNCTYPE(c.c_int, c.c_void_p, c.c_void_p)(stream.get_next)(c.addressof(stream), c.addressof(array)) == 0
            arrays.append(array)
            schemas.append(schema)
        release(stream)
        library.zarrow_close_reader(reader)
        reader = None
        received = [pa.Array._import_from_c(c.addressof(a), c.addressof(s)).to_pylist() for a, s in zip(arrays, schemas)]
        assert received == [[1, -2, 3], [-4, 5, -6]], received
    finally:
        release(stream)
        if reader:
            library.zarrow_close_reader(reader)
        for value in arrays + schemas:
            release(value)
    print("PASS Arrow stream arrays remain valid after stream and reader release")


if __name__ == "__main__":
    main()
