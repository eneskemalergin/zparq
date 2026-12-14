import ctypes
import sys
import pyarrow as pa

library = ctypes.CDLL("zig-out/lib/libexample.so")
library.parquet_open.restype = ctypes.c_void_p
library.parquet_close.argtypes = [ctypes.c_void_p]
capsule = ctypes.pythonapi.PyCapsule_New
capsule.argtypes, capsule.restype = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_void_p], ctypes.py_object


class File:
    """The rows of a Parquet file, for every library that takes an Arrow stream."""

    def __init__(self, path):
        self.stream = (ctypes.c_void_p * 5)()  # an ArrowArrayStream: four functions and a pointer
        self.source = library.parquet_open(path.encode(), self.stream)
        if not self.source:
            raise OSError(f"cannot read {path}")

    def __arrow_c_stream__(self, requested_schema=None):
        return capsule(ctypes.addressof(self.stream), b"arrow_array_stream", None)

    def close(self):
        library.parquet_close(self.source)


if __name__ == "__main__":
    file = File(sys.argv[1])
    table = pa.table(file)
    file.close()
    print(table.schema)
    for row in table.slice(48, 2).to_pylist():
        print(*row.values())
