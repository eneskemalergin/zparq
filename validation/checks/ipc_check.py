"""Verify Arrow IPC streams and files with PyArrow, in both directions.

Each Parquet input is written by zarrow as an IPC stream and as an IPC file, each
uncompressed, with zstd, and with LZ4 frames. PyArrow reads every output, and its
schema and values must equal the Parquet file's. The string fields are written
again as dictionary arrays and as view arrays, and PyArrow decodes those before
the comparison.

PyArrow writes the same kinds with each codec, and zarrow reads and rewrites each
output. PyArrow must read every rewrite with the same schema and values.

The explicit output directory keeps every file. Existing outputs are never
overwritten.
"""

import argparse
import json
from pathlib import Path
import subprocess

import pyarrow as pa
import pyarrow.ipc as ipc
import pyarrow.parquet as pq

from equality import equal_values

CODECS = (("none", None), ("zstd", "zstd"), ("lz4", "lz4"))
KINDS = ("stream", "file")


def read_ipc(path, kind):
    if kind == "file":
        with pa.memory_map(str(path)) as source:
            return ipc.open_file(source).read_all()
    with pa.OSFile(str(path)) as source:
        return ipc.open_stream(source).read_all()


def decoded(table):
    """The table with dictionary and view columns replaced by their values."""
    columns = []
    for column in table.columns:
        if pa.types.is_dictionary(column.type):
            column = column.cast(column.type.value_type)
        elif pa.types.is_string_view(column.type):
            column = column.cast(pa.string())
        elif pa.types.is_binary_view(column.type):
            column = column.cast(pa.binary())
        columns.append(column)
    return pa.Table.from_arrays(columns, names=table.column_names)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", required=True, type=Path)
    parser.add_argument("--rewrite", required=True, type=Path)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("inputs", nargs="+", type=Path)
    args = parser.parse_args()
    args.directory.mkdir(parents=True, exist_ok=True)
    results = []
    failures = 0

    def check(name, expected, actual):
        nonlocal failures
        if equal_values(expected, actual):
            results.append({"case": name, "status": "pass"})
            return
        failures += 1
        results.append({"case": name, "status": "fail"})
        print(f"FAIL {name}: schema or values differ", flush=True)

    def fresh(path):
        if path.exists():
            raise FileExistsError(path)
        return path

    for number, source in enumerate(args.inputs):
        source = source.resolve()
        table = pq.read_table(source)
        strings = [i for i, field in enumerate(table.schema) if pa.types.is_string(field.type) or pa.types.is_binary(field.type)]
        for kind in KINDS:
            for label, codec in CODECS:
                target = fresh(args.directory / f"{number}-zarrow-{kind}-{label}.arrow")
                command = [args.write.resolve(), source, target, kind, codec or "none"]
                subprocess.run([str(part) for part in command], check=True, capture_output=True, timeout=600)
                check(f"{source.name} zarrow {kind} {label}", table, read_ipc(target, kind))
            if strings:
                for mode, flag in (("dictionary", "--dictionary"), ("views", "--views")):
                    target = fresh(args.directory / f"{number}-zarrow-{kind}-{mode}.arrow")
                    command = [args.write.resolve(), source, target, kind, "none", flag, *map(str, strings)]
                    subprocess.run([str(part) for part in command], check=True, capture_output=True, timeout=600)
                    check(f"{source.name} zarrow {kind} {mode}", table, decoded(read_ipc(target, kind)))
        for kind in KINDS:
            for label, codec in CODECS:
                made = fresh(args.directory / f"{number}-pyarrow-{kind}-{label}.arrow")
                options = ipc.IpcWriteOptions(compression=codec)
                with pa.OSFile(str(made), "wb") as sink:
                    writer_class = ipc.new_file if kind == "file" else ipc.new_stream
                    with writer_class(sink, table.schema, options=options) as writer:
                        writer.write_table(table, max_chunksize=65536)
                rewritten = fresh(args.directory / f"{number}-rewrite-{kind}-{label}.arrow")
                command = [args.rewrite.resolve(), made, rewritten, kind, "none"]
                subprocess.run([str(part) for part in command], check=True, capture_output=True, timeout=600)
                check(f"{source.name} pyarrow {kind} {label} through zarrow", table, read_ipc(rewritten, kind))
        print(f"PASS {source.name}: {len(KINDS) * len(CODECS) * 2 + len(KINDS) * 2} IPC cases", flush=True)

    print(json.dumps({"cases": len(results), "failures": failures}))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
