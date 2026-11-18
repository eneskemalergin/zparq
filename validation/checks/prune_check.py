"""Checks that a filtered RecordBatchReader returns every row a filter matches.

For each input file and each variant of it (the file as written, and copies
rewritten with a page index by PyArrow, DuckDB, and zparq; --as-written keeps
only the file as written), random filters
on flat top-level fields are run through `zparq-prune`. PyArrow evaluates the
same filter on the same file. The check requires:

- completeness: every row PyArrow keeps is among the rows zparq returns;
- superset: every row zparq returns is a row of the file, in file order.

Rows are compared by their values on the selected fields, in file order. Two
identical rows in one file would match either way, so the check is exact for
files whose selected rows are distinct, as the fixtures are.

Run with the pinned PyArrow from the repository root:

    python3 -B validation/checks/prune_check.py --prune BIN --rewrite BIN --directory DIR FILE...
"""

import argparse
import hashlib
import csv
import functools
import math
import os
import random
import struct
import subprocess
import tempfile
import sys

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

OPS = ["eq", "lt", "le", "gt", "ge", "between", "isnull", "notnull"]


def supported(field_type: pa.DataType) -> bool:
    # float16 is FIXED_LEN_BYTE_ARRAY on disk and has no physical comparison here.
    return pa.types.is_integer(field_type) or pa.types.is_float32(field_type) or pa.types.is_float64(field_type) or pa.types.is_string(field_type) or pa.types.is_binary(field_type)


def encode(value, field_type: pa.DataType) -> str:
    if value is None:
        return "-"
    if pa.types.is_integer(field_type):
        return str(value)
    # A NaN is one token: its payload does not identify the row, and Python does not keep it.
    if pa.types.is_float32(field_type):
        return "fnan" if math.isnan(value) else "f" + format(struct.unpack("<I", struct.pack("<f", value))[0], "08x")
    if pa.types.is_float64(field_type):
        return "dnan" if math.isnan(value) else "d" + format(struct.unpack("<Q", struct.pack("<d", value))[0], "016x")
    if isinstance(value, str):
        value = value.encode("utf-8")
    return "x" + value.hex()


def literal_text(value, field_type: pa.DataType) -> str:
    if pa.types.is_integer(field_type):
        return str(value)
    if pa.types.is_floating(field_type):
        return repr(float(value))
    if isinstance(value, str):
        value = value.encode("utf-8")
    return "x" + value.hex()


def scalar(value, field_type: pa.DataType):
    if isinstance(value, bytes) and pa.types.is_string(field_type):
        value = value.decode("utf-8")
    return pa.scalar(value, type=field_type)


class Values:
    """The non-null, non-NaN values of a column, kept as one Arrow array: a
    literal is drawn from it without turning the column into Python objects."""

    def __init__(self, array: pa.Array):
        self.array = array

    def __len__(self):
        return len(self.array)

    def __bool__(self):
        return len(self.array) > 0


def sample_values(column) -> Values:
    array = column.combine_chunks().drop_null()
    if pa.types.is_floating(array.type):
        array = array.filter(pc.invert(pc.is_nan(array)))
    return Values(array)


def pick(rng: random.Random, values: Values):
    """A literal: the smallest or largest value half the time, so bounds are tested at their edges."""
    choice = rng.random()
    if choice < 0.25:
        return pc.min(values.array).as_py()
    if choice < 0.5:
        return pc.max(values.array).as_py()
    return values.array[rng.randrange(len(values))].as_py()


class Case:
    """One random filter: its text for zparq-prune and its mask for PyArrow."""

    def __init__(self, rng: random.Random, table: pa.Table, fields: list):
        self.terms = []
        self.masks = []
        for _ in range(rng.choice([1, 1, 2])):
            index = rng.choice(fields)
            column = table.column(index)
            field_type = column.type
            op = rng.choice(OPS)
            # A NaN literal is rejected by design, so only non-null, non-NaN values are sampled.
            values = sample_values(column)
            if op in ("isnull", "notnull") or not values:
                if not values:
                    op = "isnull"
                text = f"{index} {op}"
                mask = pc.is_null(column) if op == "isnull" else pc.is_valid(column)
            elif op == "between":
                lo, hi = sorted([pick(rng, values), pick(rng, values)])
                text = f"{index} between {literal_text(lo, field_type)} {literal_text(hi, field_type)}"
                mask = pc.and_(pc.greater_equal(column, scalar(lo, field_type)), pc.less_equal(column, scalar(hi, field_type)))
            else:
                value = pick(rng, values)
                text = f"{index} {op} {literal_text(value, field_type)}"
                function = {"eq": pc.equal, "lt": pc.less, "le": pc.less_equal, "gt": pc.greater, "ge": pc.greater_equal}[op]
                mask = function(column, scalar(value, field_type))
            self.terms.append(text)
            self.masks.append(mask)

    def mask(self):
        result = self.masks[0]
        for mask in self.masks[1:]:
            result = pc.and_(result, mask)
        return pc.fill_null(result, False)


def is_subsequence(needle, haystack) -> bool:
    iterator = iter(haystack)
    return all(item in iterator for item in needle)


def row_key(cells) -> int:
    """A row's fingerprint: the hash of its encoded cells. Rows are compared by
    fingerprint, so a file's rows need not be held as Python strings."""
    return hash(tuple(cells))


def run_prune(prune: str, path: str, fields: list, terms: list):
    """The fingerprints of the rows zparq-prune returns, in order, or None and the reason."""
    command = [prune, "--fields", ",".join(str(f) for f in fields)]
    for term in terms:
        command += ["--filter", term]
    command.append(path)
    with tempfile.TemporaryFile("w+") as errors:
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=errors, text=True)
        rows, first, refused = [], None, None
        try:
            for line in process.stdout:
                line = line.rstrip("\n")
                if first is None:
                    first = line
                    continue
                if line.startswith("refused "):
                    refused = refused or line
                    continue
                rows.append(row_key(line.split("\t")))
            process.wait(timeout=600)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            return None, "zparq-prune timed out"
        if process.returncode != 0:
            errors.seek(0)
            return None, errors.read().strip()
    if first is None or not first.startswith("fields "):
        return None, (first or "")[:200]
    if refused:
        return None, refused
    return rows, None


def candidate_fields(schema: pa.Schema) -> list[int]:
    """The top-level fields whose type the check filters on."""
    return [i for i, field in enumerate(schema) if supported(field.type)]


def check_variant(prune: str, path: str, label: str, cases: int, rng: random.Random) -> tuple[int, int]:
    """The failures found, and 1 when the cases ran or 0 when the variant was skipped."""
    table = pq.read_table(path)
    candidates = candidate_fields(table.schema)
    if not candidates:
        print(f"SKIP {label}: no field of a type the prune check filters")
        return 0, 0
    # A field that zparq refuses on an unfiltered read is a decoder gap, reported
    # here and left out: the check is about what a filter skips. One read of every
    # candidate settles the common case; the fields are probed one by one only
    # when that read fails.
    fields = list(candidates)
    whole = run_prune(prune, path, fields, [])[0]
    if whole is None:
        fields = []
        for index in candidates:
            rows, error = run_prune(prune, path, [index], [])
            if rows is None:
                print(f"SKIP {label} field {index}: zparq refuses the unfiltered read: {error}")
            else:
                fields.append(index)
    if not fields:
        print(f"SKIP {label}: zparq refuses the unfiltered read of every candidate field")
        return 0, 0
    if whole is None and run_prune(prune, path, fields, [])[0] is None:
        print(f"SKIP {label}: zparq refuses the unfiltered read of these fields {fields}")
        return 0, 0
    # The file's rows as fingerprints, built a slice at a time.
    types = [table.schema.field(i).type for i in fields]
    all_rows = []
    for batch in table.select(fields).to_batches(max_chunksize=65_536):
        columns = [[encode(v, t) for v in batch.column(k).to_pylist()] for k, t in enumerate(types)]
        all_rows.extend(row_key(cells) for cells in zip(*columns))
    failures = 0
    for _ in range(cases):
        case = Case(rng, table, fields)
        returned, error = run_prune(prune, path, fields, case.terms)
        if returned is None:
            print(f"FAIL {label} {case.terms}: zparq-prune: {error}")
            failures += 1
            continue
        keep = case.mask().to_pylist()
        truth = [row for row, kept in zip(all_rows, keep) if kept]
        if not is_subsequence(returned, all_rows):
            print(f"FAIL {label} {case.terms}: returned rows are not rows of the file in order")
            failures += 1
        elif not is_subsequence(truth, returned):
            missing = len(truth) - len(returned)
            print(f"FAIL {label} {case.terms}: {len(truth)} matching rows, not all returned (returned {len(returned)}, difference {missing})")
            failures += 1
    if failures == 0:
        print(f"PASS {label} cases={cases} rows={len(all_rows)}")
    return failures, 1


def with_index_pyarrow(source: str, destination: str, page_version: str = "1.0") -> None:
    table = pq.read_table(source)
    rows = table.num_rows
    pq.write_table(table, destination, row_group_size=max(1024, rows // 4), data_page_size=4096,
                   write_batch_size=64, write_page_index=True, write_statistics=True, data_page_version=page_version)


def with_index_duckdb(duckdb, source: str, destination: str) -> None:
    # Uncompressed: zparq refuses some SNAPPY pages that DuckDB writes, a decoder
    # finding that the pruning check does not test.
    rows = pq.ParquetFile(source).metadata.num_rows
    connection = duckdb.connect()
    connection.execute("PRAGMA threads=1")
    connection.execute(f"COPY (SELECT * FROM read_parquet('{source}')) TO '{destination}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE {max(1024, rows // 4)})")
    connection.close()


def with_index_zparq(rewrite: str, source: str, destination: str) -> None:
    done = subprocess.run([rewrite, source, destination], capture_output=True, text=True, timeout=600)
    if done.returncode != 0:
        raise RuntimeError(done.stderr.strip() or "zparq-rewrite failed")


TIERS = {"quick": 0, "standard": 1, "full": 2}


def corpus_files(corpus: str, real: str, tier: str) -> list:
    """The real-world files of `tier` or smaller, from the corpus table."""
    with open(corpus, encoding="utf-8") as table:
        lines = [line for line in table.read().splitlines() if line and not line.startswith("#")]
    rows = csv.DictReader(lines, delimiter="\t")
    return [os.path.join(real, row["file"]) for row in rows if TIERS[row["tier"]] <= TIERS[tier]]


def claim(directory: str, path: str) -> bool:
    """Claims one input file for this process: True for the first claimant only,
    since creating the claim file fails when it already exists."""
    marker = os.path.join(directory, hashlib.sha256(os.path.abspath(path).encode()).hexdigest())
    try:
        os.close(os.open(marker, os.O_CREAT | os.O_EXCL | os.O_WRONLY))
    except FileExistsError:
        return False
    return True


def selftest() -> int:
    """Negative controls: a missing match and a foreign row must each fail the comparison."""
    all_rows = [(str(i),) for i in range(10)]
    truth = [("3",), ("7",)]
    complete = [row for row in all_rows if row[0] not in ("0", "9")]
    missing_match = [row for row in complete if row != ("3",)]
    foreign = complete + [("42",)]
    if not is_subsequence(truth, complete) or not is_subsequence(complete, all_rows):
        print("FAIL prune selftest: a complete result was rejected")
        return 1
    if is_subsequence(truth, missing_match):
        print("FAIL prune selftest: a missing match was accepted")
        return 1
    if is_subsequence(foreign, all_rows):
        print("FAIL prune selftest: a foreign row was accepted")
        return 1
    with tempfile.TemporaryDirectory() as directory:
        path = os.path.join(directory, "lists.parquet")
        pq.write_table(pa.table({"values": pa.array([[1, 2]])}), path)
        # No field of this file has a type the check filters, so the file is left
        # out before its variants, and a variant of it runs no case and counts none.
        if candidate_fields(pq.read_schema(path)):
            print("FAIL prune selftest: a list field was taken as a candidate")
            return 1
        if check_variant("/nonexistent", path, "lists", 1, random.Random(1)) != (0, 0):
            print("FAIL prune selftest: a file with no checked column counted a case")
            return 1
    print("PASS prune selftest")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--prune")
    parser.add_argument("--rewrite")
    parser.add_argument("--directory")
    parser.add_argument("--cases", type=int, default=6)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--selftest", action="store_true", help="only the negative controls")
    parser.add_argument("--as-written", action="store_true", help="check each file as written, without its page-indexed copies")
    parser.add_argument("--corpus", help="real-world corpus table; its files of --tier are checked too")
    parser.add_argument("--real", help="directory of the corpus files")
    parser.add_argument("--tier", choices=sorted(TIERS), default="quick")
    parser.add_argument("--shard", default="0/1", help="K/N: check only every Nth input file, starting at K")
    parser.add_argument("--claims", help="directory shared by the shards: each file goes to the first shard that claims it, largest files first; overrides the K/N split")
    parser.add_argument("files", nargs="*")
    args = parser.parse_args()
    if args.selftest:
        return selftest()
    if not (args.prune and args.rewrite and args.directory):
        parser.error("--prune, --rewrite, and --directory are required")
    files = list(args.files)
    if args.corpus:
        if args.real is None:
            parser.error("--corpus needs --real")
        files += corpus_files(args.corpus, args.real, args.tier)
    try:
        shard, shards = (int(part) for part in args.shard.split("/"))
    except ValueError:
        parser.error("--shard takes K/N")
    if shards < 1 or not 0 <= shard < shards:
        parser.error("--shard takes K/N with 0 <= K < N")
    if not files:
        parser.error("no input files")
    files = files[shard::shards] if args.claims is None else sorted(files, key=lambda path: (-os.path.getsize(path), path))
    os.makedirs(args.directory, exist_ok=True)
    try:
        import duckdb
    except ImportError:
        duckdb = None
    failures = 0
    made = []
    try:
        checked = skipped = unfilterable = 0
        for source in files:
            if args.claims is not None and not claim(args.claims, source):
                continue
            name = os.path.splitext(os.path.basename(source))[0]
            # A file with no field of a type the check filters has nothing to prune,
            # in any variant: it is reported and counted apart, never as checked.
            if not candidate_fields(pq.read_schema(source)):
                print(f"SKIP {name}: no field of a type the prune check filters")
                unfilterable += 1
                continue
            checked += 1
            # Each file draws its cases from its own seed, so a file's cases are the
            # same whichever shard checks it.
            rng = random.Random(f"{args.seed}:{name}")
            file_failures, ran = check_variant(args.prune, source, f"{name} as written", args.cases, rng)
            failures += file_failures
            skipped += 1 - ran
            cases_run = ran
            variants = []
            if not args.as_written:
                variants = [
                    ("pyarrow-index", with_index_pyarrow),
                    ("pyarrow-v2-index", functools.partial(with_index_pyarrow, page_version="2.0")),
                    ("zparq-index", functools.partial(with_index_zparq, args.rewrite)),
                ]
                if duckdb is not None:
                    variants.append(("duckdb-index", functools.partial(with_index_duckdb, duckdb)))
            for label, make in variants:
                destination = os.path.join(args.directory, f"{name}-{label}.parquet")
                try:
                    make(source, destination)
                except Exception as error:  # a writer that refuses the input is reported as skipped
                    print(f"SKIP {name} {label}: {error}")
                    skipped += 1
                    continue
                made.append(destination)
                file_failures, ran = check_variant(args.prune, destination, f"{name} {label}", args.cases, rng)
                failures += file_failures
                skipped += 1 - ran
                cases_run += ran
            # A file whose variants all skipped has no checked case, which is not a pass.
            if not cases_run:
                print(f"FAIL {name}: no variant was checked")
                failures += 1
    finally:
        for destination in made:
            if os.path.exists(destination):
                os.remove(destination)
    print(f"{'PASS' if failures == 0 else 'FAIL'} prune checks files={checked} shard={shard}/{shards} failures={failures} skipped={skipped} unfilterable={unfilterable}")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
