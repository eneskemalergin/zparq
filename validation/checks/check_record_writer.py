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

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from dump_text import FIXED_LEN_BYTE_ARRAY, INT32, INT64, INT96, Leaf, numbers
from equality import equal_values, plain, row_difference

TIERS = {"quick": 0, "standard": 1, "full": 2}


def corpus_files(corpus, real, tier):
    """The real-world files of `tier` or smaller, from the corpus table."""
    lines = [line for line in corpus.read_text().splitlines() if line and not line.startswith("#")]
    return [real / row["file"] for row in csv.DictReader(lines, delimiter="\t") if TIERS[row["tier"]] <= TIERS[tier]]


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
    and the output's nanoseconds are floored to the same unit, as integers: a double
    holds no nanoseconds of a date today."""
    if not int96:
        return "*", "*"
    source = "* REPLACE (" + ", ".join(f'epoch_us("{name}") AS "{name}"' for name in int96) + ")"
    target = "* REPLACE (" + ", ".join(f'(epoch_ns("{name}") - ((epoch_ns("{name}") % 1000) + 1000) % 1000) // 1000 AS "{name}"' for name in int96) + ")"
    return source, target


def parquet_rs_leaves(dump, path, as_numbers=()):
    """A digest of parquet-rs's reading of each leaf of `path`, keyed by the leaf's
    path (`summarize`). The dump is read a line at a time, so a file's values are
    never held whole."""
    with subprocess.Popen([str(dump), str(path)], stdout=subprocess.PIPE) as process:
        leaves = summarize(process.stdout, as_numbers)
        if process.wait() != 0:
            raise subprocess.CalledProcessError(process.returncode, [str(dump), str(path)])
    return leaves


def summarize(lines, as_numbers=()):
    """Each leaf's row count, physical type, and digests of its levels and values, from
    the lines of a dump (one per row group and leaf). The digests are of the text with a
    comma after each element, so they do not depend on how the rows are cut into groups.
    The leaves whose index `as_numbers` holds are hashed as integers instead
    (dump_text.numbers), so two storages of one value compare equal."""
    leaves = {}
    for line in lines:
        leaf = Leaf(line)
        key = tuple(leaf.head["path"])
        known = leaves.get(key)
        if known is None:
            known = leaves[key] = {"rows": 0, "physical": leaf.head["physical"], "definition_levels": hashlib.sha256(),
                                   "repetition_levels": hashlib.sha256(), "values": hashlib.sha256()}
        known["rows"] += leaf.head["rows"]
        number = leaf.head["column"] in as_numbers
        if number:
            known["physical"] = "number"
        for field, text in (("definition_levels", leaf.definition), ("repetition_levels", leaf.repetition), ("values", numbers(leaf) if number else leaf.values)):
            known[field].update(text)
            if text and not (number and field == "values"):
                known[field].update(b",")
    return {key: {name: value if name in ("rows", "physical") else value.hexdigest() for name, value in leaf.items()} for key, leaf in leaves.items()}


# The storages in which the writer may write another type's values: an INT96 as INT64
# nanoseconds, and a DECIMAL's INT32 or INT64 as big-endian bytes.
RESTORED = {("INT96", "INT64"), ("INT32", "FIXED_LEN_BYTE_ARRAY"), ("INT64", "FIXED_LEN_BYTE_ARRAY")}


def restored_columns(source, target):
    """The indices of the leaves that the output stores in another physical type."""
    before, after = pq.ParquetFile(source).schema, pq.ParquetFile(target).schema
    return {index for index in range(min(len(before), len(after)))
            if (before.column(index).physical_type, after.column(index).physical_type) in RESTORED}


def compare_leaves(expected, actual):
    """What differs between two summaries of leaves, keyed by path, or None."""
    if expected.keys() != actual.keys():
        return f"leaves {sorted(expected)} != {sorted(actual)}"
    for key, leaf in expected.items():
        other = actual[key]
        if leaf["rows"] != other["rows"]:
            return f"{key}: rows {leaf['rows']} != {other['rows']}"
        if (leaf["definition_levels"], leaf["repetition_levels"]) != (other["definition_levels"], other["repetition_levels"]):
            return f"{key}: levels differ"
        if leaf["physical"] != other["physical"]:
            return f"{key}: physical type {leaf['physical']} != {other['physical']}"
        if leaf["values"] != other["values"]:
            return f"{key}: values differ"
    return None


def parquet_rs_difference(dump, source, target):
    """What differs between parquet-rs's reading of the input and of the output.
    The repeated group of a MAP is named key_value in the input and entries in
    the output. The name is not data, and the schema check of PyArrow still
    compares every other name. A file without rows has an empty row group or none,
    so a leaf without rows is left out."""

    def canonical(leaves):
        return {tuple("key_value" if part == "entries" else part for part in key): leaf for key, leaf in leaves.items() if leaf["rows"]}

    restored = restored_columns(source, target)
    return compare_leaves(canonical(parquet_rs_leaves(dump, source, restored)), canonical(parquet_rs_leaves(dump, target, restored)))


def dump_leaf(physical, values, rows=None, definition=(), repetition=()):
    """A line of a parquet-rs dump for the selftest."""
    return json.dumps({"group": 0, "column": 0, "path": ["t"], "max_definition_level": 1, "max_repetition_level": 0, "values": list(values),
                       "physical": physical, "rows": len(definition) if rows is None else rows,
                       "definition_levels": list(definition), "repetition_levels": list(repetition)}, separators=(",", ":")).encode() + b"\n"


def selftest() -> int:
    """Negative controls for the INT96 conversion and the parquet-rs comparison: a
    correct INT96 value and its INT64 nanoseconds must agree, and each change must
    be reported."""
    failures = []
    for hex_text, nanoseconds in (("ffff4e91944e00008b3d2500", -1), ("00000000000000008c3d2500", 0),
                                  ("0000ba1dd2050000c26a2500", 10**18)):
        if numbers(Leaf(dump_leaf(INT96, [hex_text]))) != nanoseconds.to_bytes(8, "big", signed=True):
            failures.append(f"INT96 {hex_text} is not {nanoseconds} ns")

    def one(*leaf, **counts):
        return summarize([dump_leaf(*leaf, **counts)], {0})

    expected = one(INT96, ["ffff4e91944e00008b3d2500", "00000000000000008c3d2500"], definition=(1, 1))
    if compare_leaves(expected, one(INT64, ["ffffffffffffffff", "0000000000000000"], definition=(1, 1))) is not None:
        failures.append("an INT96 leaf and its INT64 nanoseconds were reported different")
    decimal = one(INT64, ["ffffffffffffffff", "0500000000000000"], definition=(1, 1))
    for minus_one, five in (("ffffffffffffffff", "0000000000000005"), ("ffff", "0005"), ("ff" * 16, "00" * 15 + "05")):
        if compare_leaves(decimal, one(FIXED_LEN_BYTE_ARRAY, [minus_one, five], definition=(1, 1))) is not None:
            failures.append(f"a DECIMAL's INT64 value and its {len(five) // 2} big-endian bytes were reported different")
    if compare_leaves(decimal, one(FIXED_LEN_BYTE_ARRAY, ["ffffffffffffffff", "0000000000000006"], definition=(1, 1))) is None:
        failures.append("a changed DECIMAL value was not reported")
    if compare_leaves(one(INT32, ["ffffffff", "05000000"], definition=(1, 1)), one(FIXED_LEN_BYTE_ARRAY, ["ffffff", "000005"], definition=(1, 1))) is not None:
        failures.append("a DECIMAL's INT32 value and its big-endian bytes were reported different")
    for large in ("01" + "00" * 8, "00" + "ff" * 8, "ff" + "00" * 8):
        try:
            numbers(Leaf(dump_leaf(FIXED_LEN_BYTE_ARRAY, [large])))
            failures.append(f"{large}, which needs more than eight bytes, was taken as a number of eight")
        except ValueError:
            pass
    expected = summarize([dump_leaf(INT64, ["ffffffffffffffff"], definition=(1,)), dump_leaf(INT64, ["0000000000000000"], definition=(1,))])
    if compare_leaves(expected, summarize([dump_leaf(INT64, ["ffffffffffffffff", "0000000000000000"], definition=(1, 1))])) is not None:
        failures.append("the same rows in one group and in two were reported different")
    controls = {
        "a changed INT64 value": summarize([dump_leaf(INT64, ["ffffffffffffffff", "0000000000000001"], definition=(1, 1))]),
        "a changed level": summarize([dump_leaf(INT64, ["ffffffffffffffff", "0000000000000000"], definition=(1, 0))]),
        "a changed row count": summarize([dump_leaf(INT64, ["ffffffffffffffff", "0000000000000000"], rows=3, definition=(1, 1))]),
        "a changed physical type": summarize([dump_leaf(INT32, ["ffffffff", "00000000"], definition=(1, 1))]),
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


def duckdb_reads(connection, path):
    """Whether DuckDB reads every value of a file."""
    try:
        connection.execute("SELECT count(*) FROM (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM read_parquet(?))", [str(path)] * 2)
        return True
    except duckdb.Error:
        return False


def main():

    if "--selftest" in sys.argv[1:]:
        return selftest()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--record-write", required=True, type=Path)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--group-rows", type=int, default=None)
    parser.add_argument("--options", default="", help="more options of zparq-record-write, in one argument")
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
        command += args.options.split()
        subprocess.run([str(part) for part in command], check=True, capture_output=True, timeout=900)
        expected = plain(pq.read_table(source))
        actual = pq.read_table(target, page_checksum_verification=True)
        if not equal_values(expected, actual):
            raise AssertionError(f"PyArrow schema, nulls, or values differ: {target}")
        columns, target_columns = duckdb_columns(int96_top_level_columns(source))
        readers = "PyArrow, DuckDB, and parquet-rs"
        try:
            if row_difference(connection, source, target, columns, target_columns):
                raise AssertionError(f"DuckDB rows differ: {target}")
        except duckdb.Error:
            if duckdb_reads(connection, source):
                raise
            # An input that DuckDB refuses leaves it nothing to compare with.
            readers = "PyArrow and parquet-rs, DuckDB refuses the input"
        difference = parquet_rs_difference(args.parquet_rs_dump.resolve(), source, target)
        if difference:
            raise AssertionError(f"parquet-rs reads the output differently: {target}: {difference}")
        metadata = pq.ParquetFile(target).metadata
        if metadata.num_rows != pq.ParquetFile(source).metadata.num_rows:
            raise AssertionError(f"row count differs: {target}")
        results.append({"source": str(source), "output": str(target), "rows": metadata.num_rows,
                        "row_groups": metadata.num_row_groups, "bytes": target.stat().st_size,
                        "status": "pass"})
        print(f"PASS {source.name}: {readers}, {metadata.num_row_groups} row groups", flush=True)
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
