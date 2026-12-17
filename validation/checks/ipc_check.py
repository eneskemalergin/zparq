"""Verify Arrow IPC streams and files with PyArrow, in both directions.

Each Parquet input is written by zparq as an IPC stream and as an IPC file, each
uncompressed, with zstd, and with LZ4 frames. PyArrow reads every output, and its
schema and values must equal the Parquet file's. The string fields are written
again as dictionary arrays and as view arrays, and PyArrow decodes those before
the comparison. With 64-bit offsets, strings and lists are written as large
types, and PyArrow must read them as the same values in large types.

PyArrow writes the same kinds with each codec, and zparq reads and rewrites each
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

from equality import equal_values, plain, plain_uuids

CODECS = (("none", None), ("zstd", "zstd"), ("lz4_frame", "lz4"))
KINDS = ("stream", "file")


def read_ipc(path, kind):
    if kind == "file":
        with pa.memory_map(str(path)) as source:
            return ipc.open_file(source).read_all()
    with pa.OSFile(str(path)) as source:
        return ipc.open_stream(source).read_all()


def pyarrow_files(stream_path):
    """Whether PyArrow writes the batches of an IPC stream as an IPC file: a
    file holds one dictionary per field, so batches whose dictionaries differ
    are refused."""
    reader = ipc.open_stream(str(stream_path))
    try:
        with ipc.new_file(pa.BufferOutputStream(), reader.schema) as writer:
            for batch in reader:
                writer.write_batch(batch)
    except pa.ArrowInvalid as error:
        if "replacement" not in str(error):
            raise
        return False
    return True


def large_type(kind):
    """The type with 64-bit offsets in place of 32-bit ones. Arrow has no map with
    64-bit offsets, so a map keeps its own offsets and its keys and values take
    large types."""
    if pa.types.is_map(kind):
        return pa.map_(large_type(kind.key_type), kind.item_field.with_type(large_type(kind.item_type)), kind.keys_sorted)
    if pa.types.is_string(kind):
        return pa.large_string()
    if pa.types.is_binary(kind):
        return pa.large_binary()
    if pa.types.is_list(kind):
        return pa.large_list(kind.value_field.with_type(large_type(kind.value_type)))
    if pa.types.is_struct(kind):
        return pa.struct([pa.field(field.name, large_type(field.type), field.nullable) for field in kind])
    return kind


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
    return pa.Table.from_arrays(columns, schema=pa.schema([field.with_type(column.type) for field, column in zip(table.schema, columns)]))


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
        cases_before = len(results)
        read = plain_uuids(pq.read_table(source))
        table = plain(read)
        strings = [i for i, field in enumerate(table.schema) if pa.types.is_string(field.type) or pa.types.is_binary(field.type)]
        for kind in KINDS:
            for label, codec in CODECS:
                target = fresh(args.directory / f"{number}-zparq-{kind}-{label}.arrow")
                command = [args.write.resolve(), source, target, kind, label]
                subprocess.run([str(part) for part in command], check=True, capture_output=True, timeout=600)
                check(f"{source.name} zparq {kind} {label}", table, read_ipc(target, kind))
            if strings:
                for mode, flag in (("dictionary", "--dictionary"), ("views", "--views")):
                    target = fresh(args.directory / f"{number}-zparq-{kind}-{mode}.arrow")
                    command = [args.write.resolve(), source, target, kind, "none", flag, ",".join(map(str, strings))]
                    name = f"{source.name} zparq {kind} {mode}"
                    if kind == "file" and mode == "dictionary" and not pyarrow_files(args.directory / f"{number}-zparq-stream-{mode}.arrow"):
                        # A file holds one dictionary per field. PyArrow refuses these
                        # batches as a file, so zparq must refuse them by name.
                        run = subprocess.run([str(part) for part in command], capture_output=True, timeout=600)
                        refused = run.returncode != 0 and b"DictionaryReplacement" in run.stderr
                        results.append({"case": name, "status": "pass" if refused else "fail"})
                        if not refused:
                            failures += 1
                            print(f"FAIL {name}: written although PyArrow refuses its dictionaries as a file", flush=True)
                        continue
                    subprocess.run([str(part) for part in command], check=True, capture_output=True, timeout=600)
                    check(name, table, decoded(read_ipc(target, kind)))
        large = pa.schema([pa.field(field.name, large_type(field.type), field.nullable) for field in table.schema])
        target = fresh(args.directory / f"{number}-zparq-stream-large.arrow")
        subprocess.run([str(args.write.resolve()), str(source), str(target), "stream", "none", "--large"], check=True, capture_output=True, timeout=600)
        check(f"{source.name} zparq stream large", table.cast(large), read_ipc(target, "stream"))
        for kind in KINDS:
            for label, codec in CODECS:
                made = fresh(args.directory / f"{number}-pyarrow-{kind}-{label}.arrow")
                options = ipc.IpcWriteOptions(compression=codec)
                with pa.OSFile(str(made), "wb") as sink:
                    writer_class = ipc.new_file if kind == "file" else ipc.new_stream
                    with writer_class(sink, read.schema, options=options) as writer:
                        writer.write_table(read, max_chunksize=65536)
                rewritten = fresh(args.directory / f"{number}-rewrite-{kind}-{label}.arrow")
                command = [args.rewrite.resolve(), made, rewritten, kind, "none"]
                subprocess.run([str(part) for part in command], check=True, capture_output=True, timeout=600)
                check(f"{source.name} pyarrow {kind} {label} through zparq", read, read_ipc(rewritten, kind))
        print(f"PASS {source.name}: {len(results) - cases_before} IPC cases", flush=True)

    print(json.dumps({"cases": len(results), "failures": failures}))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
