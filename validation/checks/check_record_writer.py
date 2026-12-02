"""Verify files written by the record writer: nested rows from the reader's Arrow stream.

Each input is read through the default reader as an Arrow stream over every
field, written back by `zparq-record-write`, and the output is compared with
the input by PyArrow (schema, null positions, and values, floats by their
bits), by DuckDB (rows, both directions), and by parquet-rs (levels and
values). An INT96 column is written as INT64 nanoseconds since the Unix epoch,
so parquet-rs compares it as timestamps, and DuckDB, which reads INT96 in whole
microseconds, compares it floored to microseconds. The explicit output
directory keeps the files and a JSON report; existing outputs are never
overwritten.
"""

import argparse
import csv
import hashlib
import json
from pathlib import Path
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq

from equality import equal_values, row_difference

TIERS = {"quick": 0, "standard": 1, "full": 2}


def corpus_files(corpus, real, tier):
    """The real-world files of `tier` or smaller, from the corpus table."""
    lines = [line for line in corpus.read_text().splitlines() if line and not line.startswith("#")]
    return [real / row["file"] for row in csv.DictReader(lines, delimiter="\t") if TIERS[row["tier"]] <= TIERS[tier]]


def plain_type(kind):
    """The type Parquet stores for `kind`: the Arrow metadata of a file (large
    offsets, dictionaries, zone names) is not stored in Parquet, and the reader
    does not export it, so the source is compared in this form."""
    if pa.types.is_large_string(kind):
        return pa.string()
    if pa.types.is_large_binary(kind):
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
    return table.cast(pa.schema([plain_field(field) for field in table.schema]))


PARQUET_RS_INT32 = 1
PARQUET_RS_INT64 = 2
PARQUET_RS_INT96 = 3
PARQUET_RS_FIXED_LEN_BYTE_ARRAY = 7
JULIAN_DAY_OF_UNIX_EPOCH = 2440588
NANOSECONDS_PER_DAY = 86_400 * 10**9


def int96_top_level_columns(path):
    """The top-level INT96 columns of a Parquet file."""
    schema = pq.ParquetFile(path).schema
    columns = []
    for index in range(len(schema)):
        column = schema.column(index)
        if column.physical_type == "INT96":
            if "." in column.path:
                raise NotImplementedError(f"nested INT96 is not compared by DuckDB: {column.path}")
            columns.append(column.path)
    return columns


def duckdb_columns(int96):
    """The column lists of the DuckDB comparison. DuckDB reads an INT96 column in
    whole microseconds, floored, so the source's column is read as microseconds
    and the output's nanoseconds are floored to the same unit."""
    if not int96:
        return "*", "*"
    source = "* REPLACE (" + ", ".join(f'epoch_us("{name}") AS "{name}"' for name in int96) + ")"
    target = "* REPLACE (" + ", ".join(f'CAST(floor(epoch_ns("{name}") / 1000) AS BIGINT) AS "{name}"' for name in int96) + ")"
    return source, target


def parquet_rs_leaves(dump, path):
    """A digest of parquet-rs's reading of each leaf of `path`, keyed by the leaf's
    path (`summarize`). The dump is read a line at a time, so a file's values are
    never held whole."""
    with subprocess.Popen([str(dump), str(path)], stdout=subprocess.PIPE, text=True) as process:
        leaves = summarize(json.loads(line) for line in process.stdout if line.strip())
        if process.wait(timeout=600) != 0:
            raise subprocess.CalledProcessError(process.returncode, [str(dump), str(path)])
    return leaves


def summarize(entries):
    """Each leaf's row count, physical type, and digests of its levels and values,
    from dump entries (one per row group and leaf). Each element is hashed on its
    own, so the digests do not depend on how the rows are cut into groups. `number`
    hashes the values as integers (INT64 little-endian, INT96 as Unix nanoseconds,
    FIXED_LEN_BYTE_ARRAY big-endian), so two storages of one value compare equal."""
    leaves = {}
    for entry in entries:
        key = tuple(entry["path"])
        leaf = leaves.get(key)
        if leaf is None:
            leaf = leaves[key] = {"rows": 0, "physical": entry["physical"], "definition_levels": hashlib.sha256(),
                                  "repetition_levels": hashlib.sha256(), "values": hashlib.sha256(), "number": hashlib.sha256()}
        leaf["rows"] += entry["rows"]
        for field in ("definition_levels", "repetition_levels", "values"):
            leaf[field].update("".join(f"{item}\x1f" for item in entry[field] or ()).encode())
        convert = {PARQUET_RS_INT64: int64_value, PARQUET_RS_INT96: int96_nanoseconds,
                   PARQUET_RS_FIXED_LEN_BYTE_ARRAY: lambda text: int.from_bytes(bytes.fromhex(text), "big", signed=True)}.get(entry["physical"])
        if convert is not None:
            leaf["number"].update("".join(f"{convert(item)}\x1f" for item in entry["values"]).encode())
    return {key: {**leaf, **{field: leaf[field].hexdigest() for field in ("definition_levels", "repetition_levels", "values", "number")}}
            for key, leaf in leaves.items()}


def int96_nanoseconds(hex_text):
    """The Unix time in nanoseconds of an INT96 value: 8 bytes of nanoseconds
    within the day, then the 4-byte Julian day, both little-endian."""
    raw = bytes.fromhex(hex_text)
    day = int.from_bytes(raw[8:12], "little")
    return (day - JULIAN_DAY_OF_UNIX_EPOCH) * NANOSECONDS_PER_DAY + int.from_bytes(raw[0:8], "little")


def int64_value(hex_text):
    return int.from_bytes(bytes.fromhex(hex_text), "little", signed=True)


def compare_leaves(expected, actual):
    """What differs between two summaries of leaves, keyed by path, or None. Levels,
    row counts, and leaves must match. Two storages of the same values are compared
    as values: an INT96 leaf as nanoseconds against the INT64 nanoseconds written
    for it, and an INT64 leaf (a DECIMAL's unscaled value) against the big-endian
    FIXED_LEN_BYTE_ARRAY the writer may use for it."""
    if expected.keys() != actual.keys():
        return f"leaves {sorted(expected)} != {sorted(actual)}"
    for key, leaf in expected.items():
        other = actual[key]
        if leaf["rows"] != other["rows"]:
            return f"{key}: rows {leaf['rows']} != {other['rows']}"
        if (leaf["definition_levels"], leaf["repetition_levels"]) != (other["definition_levels"], other["repetition_levels"]):
            return f"{key}: levels differ"
        pair = (leaf["physical"], other["physical"])
        if pair in ((PARQUET_RS_INT96, PARQUET_RS_INT64), (PARQUET_RS_INT64, PARQUET_RS_FIXED_LEN_BYTE_ARRAY)):
            field = "number"
        elif leaf["physical"] == other["physical"]:
            field = "values"
        else:
            return f"{key}: physical type {leaf['physical']} != {other['physical']}"
        if leaf[field] != other[field]:
            return f"{key}: values differ"
    return None


def parquet_rs_difference(dump, source, target):
    """What differs between parquet-rs's reading of the input and of the output.
    The repeated group of a MAP is named key_value in the input and entries in
    the output. The name is not data, and the schema check of PyArrow still
    compares every other name."""

    def canonical(leaves):
        return {tuple("key_value" if part == "entries" else part for part in key): leaf for key, leaf in leaves.items()}

    return compare_leaves(canonical(parquet_rs_leaves(dump, source)), canonical(parquet_rs_leaves(dump, target)))


def dump_leaf(physical, values, rows=None, definition=(), repetition=()):
    """A parquet-rs dump entry for the selftest."""
    return {"path": ["t"], "physical": physical, "values": list(values),
            "rows": len(definition) if rows is None else rows,
            "definition_levels": list(definition), "repetition_levels": list(repetition)}


def selftest() -> int:
    """Negative controls for the INT96 conversion and the parquet-rs comparison: a
    correct INT96 value and its INT64 nanoseconds must agree, and each change must
    be reported."""
    failures = []
    for hex_text, nanoseconds in (("ffff4e91944e00008b3d2500", -1), ("00000000000000008c3d2500", 0),
                                  ("0000ba1dd2050000c26a2500", 10**18)):
        if int96_nanoseconds(hex_text) != nanoseconds:
            failures.append(f"INT96 {hex_text} is not {nanoseconds} ns")
    expected = summarize([dump_leaf(PARQUET_RS_INT96, ["ffff4e91944e00008b3d2500", "00000000000000008c3d2500"], definition=(1, 1))])
    agreeing = summarize([dump_leaf(PARQUET_RS_INT64, ["ffffffffffffffff", "0000000000000000"], definition=(1, 1))])
    if compare_leaves(expected, agreeing) is not None:
        failures.append("an INT96 leaf and its INT64 nanoseconds were reported different")
    decimal = summarize([dump_leaf(PARQUET_RS_INT64, ["ffffffffffffffff", "0500000000000000"], definition=(1, 1))])
    same_decimal = summarize([dump_leaf(PARQUET_RS_FIXED_LEN_BYTE_ARRAY, ["ffffffffffffffff", "0000000000000005"], definition=(1, 1))])
    if compare_leaves(decimal, same_decimal) is not None:
        failures.append("a DECIMAL's INT64 value and its big-endian bytes were reported different")
    if compare_leaves(decimal, summarize([dump_leaf(PARQUET_RS_FIXED_LEN_BYTE_ARRAY, ["ffffffffffffffff", "0000000000000006"], definition=(1, 1))])) is None:
        failures.append("a changed DECIMAL value was not reported")
    controls = {
        "a changed INT64 value": summarize([dump_leaf(PARQUET_RS_INT64, ["ffffffffffffffff", "0000000000000001"], definition=(1, 1))]),
        "a changed level": summarize([dump_leaf(PARQUET_RS_INT64, ["ffffffffffffffff", "0000000000000000"], definition=(1, 0))]),
        "a changed row count": summarize([dump_leaf(PARQUET_RS_INT64, ["ffffffffffffffff", "0000000000000000"], rows=3, definition=(1, 1))]),
        "a changed physical type": summarize([dump_leaf(PARQUET_RS_INT32, ["ffffffff", "00000000"], definition=(1, 1))]),
        "a missing leaf": summarize([]),
    }
    for name, actual in controls.items():
        if compare_leaves(expected, actual) is None:
            failures.append(f"{name} was not reported")
    for failure in failures:
        print(f"FAIL record writer selftest: {failure}")
    if not failures:
        print("PASS record writer selftest")
    return 1 if failures else 0


def main():
    import duckdb

    if "--selftest" in sys.argv[1:]:
        return selftest()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--record-write", required=True, type=Path)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--group-rows", type=int, default=None)
    parser.add_argument("--corpus", type=Path, help="real-world corpus table; its files of --tier are checked too")
    parser.add_argument("--real", type=Path, help="directory of the corpus files")
    parser.add_argument("--tier", choices=sorted(TIERS), default="quick")
    parser.add_argument("--skip", default="", help="comma-separated names of corpus files to leave out")
    parser.add_argument("--oracles", type=Path, help="checks/oracles.py, which compares parquet-rs with zparq on the outputs")
    parser.add_argument("--zparq-dump", type=Path)
    parser.add_argument("--parquet-rs-dump", type=Path)
    parser.add_argument("--part", default="0/1", help="K/N: check the inputs whose position, largest file first, is K modulo N")
    parser.add_argument("inputs", nargs="*", type=Path)
    args = parser.parse_args()
    inputs = list(args.inputs)
    if args.corpus:
        if args.real is None:
            parser.error("--corpus needs --real")
        left_out = set(filter(None, args.skip.split(",")))
        inputs += [path for path in corpus_files(args.corpus, args.real, args.tier) if path.name not in left_out]
    if not inputs:
        parser.error("no input files")
    part, parts = (int(value) for value in args.part.split("/"))
    if parts < 1 or not 0 <= part < parts:
        parser.error("--part needs K/N with 0 <= K < N")
    # Largest first, so the parts hold about the same number of bytes.
    inputs = sorted(inputs, key=lambda path: path.stat().st_size, reverse=True)[part::parts]
    if args.parquet_rs_dump is None:
        parser.error("--parquet-rs-dump is needed to compare the outputs with parquet-rs")
    args.directory.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect()
    connection.execute("SET threads=1")
    results = []
    for number, source in enumerate(inputs):
        source = source.resolve()
        target = args.directory / f"{number}-{source.stem}.parquet"
        if target.exists():
            raise FileExistsError(target)
        command = [args.record_write.resolve(), source, target]
        if args.group_rows:
            command += ["--group-rows", str(args.group_rows)]
        subprocess.run([str(part) for part in command], check=True, capture_output=True, timeout=900)
        expected = plain(pq.read_table(source))
        actual = pq.read_table(target, page_checksum_verification=True)
        if not equal_values(expected, actual):
            raise AssertionError(f"PyArrow schema, nulls, or values differ: {target}")
        columns, target_columns = duckdb_columns(int96_top_level_columns(source))
        if row_difference(connection, source, target, columns, target_columns):
            raise AssertionError(f"DuckDB rows differ: {target}")
        difference = parquet_rs_difference(args.parquet_rs_dump.resolve(), source, target)
        if difference:
            raise AssertionError(f"parquet-rs reads the output differently: {target}: {difference}")
        metadata = pq.ParquetFile(target).metadata
        if metadata.num_rows != pq.ParquetFile(source).metadata.num_rows:
            raise AssertionError(f"row count differs: {target}")
        results.append({"source": str(source), "output": str(target), "rows": metadata.num_rows,
                        "row_groups": metadata.num_row_groups, "bytes": target.stat().st_size,
                        "status": "pass"})
        print(f"PASS {source.name}: PyArrow and DuckDB, {metadata.num_row_groups} row groups", flush=True)
    connection.close()
    outputs = [result["output"] for result in results]
    # The cross-check below runs in a child process in this one's memory budget, so
    # the Arrow memory this process keeps pooled is handed back first.
    expected = actual = None
    pa.default_memory_pool().release_unused()
    if args.oracles:
        if args.zparq_dump is None or args.parquet_rs_dump is None:
            parser.error("--oracles needs --zparq-dump and --parquet-rs-dump")
        subprocess.run([sys.executable, "-B", str(args.oracles.resolve()), "compare", "--zparq", str(args.zparq_dump.resolve()),
                        "--zparq-layout", "record", "--parquet-rs", str(args.parquet_rs_dump.resolve()), *outputs],
                       check=True, timeout=1800)
    report = args.directory / "record-writer.json"
    with report.open("x") as output:
        json.dump({"pyarrow": pa.__version__, "parquet_rs_checked": True, "checks": results}, output, indent=2)
        output.write("\n")
    print(f"checks={len(results)} failures=0")


if __name__ == "__main__":
    sys.exit(main())
