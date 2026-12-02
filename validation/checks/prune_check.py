"""Checks that a filtered RecordBatchReader returns every row a filter matches.

For each input file and each variant of it (the file as written, and copies
rewritten with a page index by PyArrow, DuckDB, and zparq; --as-written keeps
only the file as written, as does a file over COPY_LIMIT), random filters
on flat top-level fields are run through `zparq-prune`. PyArrow evaluates the
same filter on the same file. The check requires:

- completeness: every row PyArrow keeps is among the rows zparq returns;
- superset: every row zparq returns is a row of the file, in file order.

Rows are compared by a 64-bit hash of their values on the selected fields, in
file order. Both readers are read in batches, and only the hashes of the file's
rows and one bit per row and case are kept.

Run with the pinned PyArrow from the repository root:

    python3 -B validation/checks/prune_check.py --prune BIN --rewrite BIN --directory DIR FILE...
"""

import argparse
import hashlib
import csv
import functools
import os
import random
import subprocess
import sys
import tempfile
import threading

# The row hashes run on this process's one core. Polars reads the limit on import.
os.environ["POLARS_MAX_THREADS"] = "1"

import polars as pl  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.compute as pc  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

BATCH_ROWS = 65_536
PRUNE_TIMEOUT = 600
MOST_FIELDS = 12
# Page-indexed copies are made of files whose pages hold at most this many bytes
# uncompressed. A copy has four row groups, each written from memory, and the
# larger files repeat the schemas and writers of smaller ones.
COPY_LIMIT = 1 << 30
OPS = ["eq", "lt", "le", "gt", "ge", "between", "isnull", "notnull"]


# The longest text of a literal, since a program's argument has a limit. A longer value is
# cut, and its beginning is then the literal.
LONGEST_LITERAL = 4096


def supported(field_type: pa.DataType) -> bool:
    # float16 is FIXED_LEN_BYTE_ARRAY on disk and has no physical comparison here.
    return pa.types.is_integer(field_type) or pa.types.is_float32(field_type) or pa.types.is_float64(field_type) or pa.types.is_string(field_type) or pa.types.is_binary(field_type)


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


def read_batches(path: str, names: list):
    """The columns NAMES of a file, a batch at a time. PyArrow reads ahead by default,
    which on a file of many row groups holds most of the file's column chunks."""
    for batch in pq.ParquetFile(path, pre_buffer=False).iter_batches(BATCH_ROWS, columns=names, use_threads=False):
        if batch.schema.names != names:
            raise RuntimeError(f"PyArrow read the columns {batch.schema.names}, not {names}")
        yield batch


class Values:
    """The values of one column that a literal is drawn from: neither null nor NaN,
    in file order. They are read again for each question instead of being kept."""

    def __init__(self, path: str, name: str):
        self.path, self.name = path, name
        self.count, self.low, self.high = 0, None, None
        for array in self.batches():
            self.count += len(array)
            if len(array):
                low, high = pc.min_max(array).as_py().values()
                self.low = low if self.low is None else min(self.low, low)
                self.high = high if self.high is None else max(self.high, high)

    def batches(self):
        for batch in read_batches(self.path, [self.name]):
            array = batch.column(0).drop_null()
            yield array.filter(pc.invert(pc.is_nan(array))) if pa.types.is_floating(array.type) else array

    def at(self, index: int):
        for array in self.batches():
            if index < len(array):
                return array[index].as_py()
            index -= len(array)
        raise IndexError(index)


def pick(rng: random.Random, values: Values):
    """A literal: the smallest or largest value half the time, so bounds are tested at their edges."""
    choice = rng.random()
    value = values.low if choice < 0.25 else values.high if choice < 0.5 else values.at(rng.randrange(values.count))
    return value[:LONGEST_LITERAL] if isinstance(value, (str, bytes)) else value


class Case:
    """One random filter: its text for zparq-prune and its mask for PyArrow."""

    def __init__(self, rng: random.Random, path: str, schema: pa.Schema, fields: list, values: dict):
        self.terms = []
        self.masks = []
        for _ in range(rng.choice([1, 1, 2])):
            index = rng.choice(fields)
            field_type = schema.field(index).type
            op = rng.choice(OPS)
            # A NaN literal is rejected by design, so only non-null, non-NaN values are sampled.
            if index not in values:
                values[index] = Values(path, schema.field(index).name)
            drawn = values[index]
            column = fields.index(index)
            if op in ("isnull", "notnull") or not drawn.count:
                if not drawn.count:
                    op = "isnull"
                text = f"{index} {op}"
                mask = (column, pc.is_null if op == "isnull" else pc.is_valid, [])
            elif op == "between":
                lo, hi = sorted([pick(rng, drawn), pick(rng, drawn)])
                text = f"{index} between {literal_text(lo, field_type)} {literal_text(hi, field_type)}"
                mask = (column, between, [scalar(lo, field_type), scalar(hi, field_type)])
            else:
                value = pick(rng, drawn)
                text = f"{index} {op} {literal_text(value, field_type)}"
                function = {"eq": pc.equal, "lt": pc.less, "le": pc.less_equal, "gt": pc.greater, "ge": pc.greater_equal}[op]
                mask = (column, function, [scalar(value, field_type)])
            self.terms.append(text)
            self.masks.append(mask)

    def mask(self, batch: pa.RecordBatch) -> pa.Array:
        """Which rows of a batch of the selected fields the filter keeps."""
        results = [function(batch.column(column), *literals) for column, function, literals in self.masks]
        kept = pc.fill_null(functools.reduce(pc.and_, results), False)
        # Without its validity bitmap, which is all set and as large as the mask itself.
        return pa.Array.from_buffers(pa.bool_(), len(kept), [None, kept.buffers()[1]], 0, kept.offset)


def between(column: pa.Array, lo: pa.Scalar, hi: pa.Scalar) -> pa.Array:
    return pc.and_(pc.greater_equal(column, lo), pc.less_equal(column, hi))


def fingerprints(batch: pa.RecordBatch) -> pl.Series:
    """One 64-bit hash per row of a batch. Floats are hashed by their bits, so the two
    zeros differ, and every NaN as one value: its payload does not identify the row."""
    columns = {}
    for index, column in enumerate(batch.columns):
        if pa.types.is_floating(column.type):
            bits = pa.int32() if pa.types.is_float32(column.type) else pa.int64()
            nan = pa.scalar(float("nan"), type=column.type)
            column = pc.if_else(pc.is_nan(column), nan, column).view(bits)
        columns[str(index)] = column
    return pl.from_arrow(pa.table(columns)).hash_rows(seed=1)


def mismatch(blocks: list, kept: list, returned) -> str | None:
    """Why the rows zparq returned are wrong, or None. BLOCKS holds the hashes of the
    file's rows, KEPT the masks of the rows the filter matches, block by block, and
    RETURNED yields the hashes of the returned rows. Each returned row takes the first
    file row equal to it after the one before; a matching file row that none takes was
    skipped. Equal rows match a filter alike, so the first is always a right choice."""
    source = iter(returned)
    pending = pl.Series(dtype=pl.UInt64)
    for block, mask in zip(blocks, kept):
        while len(pending) < len(block) and (more := next(source, None)) is not None:
            pending = pl.concat([pending, more], rechunk=True)
        window = pending.slice(0, len(block))
        if window.equals(block):
            pending = pending.slice(len(block))
            continue
        rows, taken = window.to_list(), 0
        for row, matches in zip(block.to_list(), mask.to_pylist()):
            if taken < len(rows) and rows[taken] == row:
                taken += 1
            elif matches:
                return "a matching row was not returned"
        pending = pending.slice(taken)
    if len(pending) or any(len(more) for more in source):
        return "returned rows are not rows of the file in order"
    return None


def run_prune(prune: str, path: str, fields: list, terms: list, types: list, check) -> str | None:
    """Runs zparq-prune and gives the batches it returns to CHECK, which returns what is
    wrong with them or None. Returns that, or why the run failed."""
    command = [prune, "--fields", ",".join(str(f) for f in fields)]
    for term in terms:
        command += ["--filter", term]
    command.append(path)
    with tempfile.TemporaryFile("w+") as errors:
        with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=errors) as process:
            limit = threading.Timer(PRUNE_TIMEOUT, process.kill)
            limit.start()
            try:
                with pa.ipc.open_stream(process.stdout) as stream:
                    problem = check(stream) if stream.schema.types == types else f"types {stream.schema.types}, PyArrow reads {types}"
            except (pa.ArrowInvalid, OSError) as error:
                problem = str(error)
            process.stdout.close()
            status = process.wait()
            limit.cancel()
        errors.seek(0)
        reason = errors.read().strip()[:200]
    if problem or status != 0:
        return "; ".join(part for part in (problem, reason or f"exit {status}") if part)
    return None


def read_through(stream) -> None:
    """Accepts any rows: an unfiltered read is only asked whether zparq refuses it."""
    for _ in stream:
        pass


def candidate_fields(schema: pa.Schema) -> list[int]:
    """The top-level fields whose type the check filters on."""
    return [i for i, field in enumerate(schema) if supported(field.type)]


def check_variant(prune: str, path: str, label: str, cases: int, rng: random.Random) -> tuple[int, int]:
    """The failures found, and 1 when the cases ran or 0 when the variant was skipped."""
    schema = pq.read_schema(path)
    candidates = candidate_fields(schema)
    if not candidates:
        print(f"SKIP {label}: no field of a type the prune check filters")
        return 0, 0
    # A field that zparq refuses on an unfiltered read is a decoder gap, reported
    # here and left out: the check is about what a filter skips. One read of every
    # candidate settles the common case; the fields are probed one by one only
    # when that read fails.
    def types_of(selected):
        return [schema.field(i).type for i in selected]

    # A wide file is checked on some of its columns, and other ones in each variant.
    candidates = sorted(rng.sample(candidates, MOST_FIELDS)) if len(candidates) > MOST_FIELDS else candidates
    fields = list(candidates)
    if run_prune(prune, path, fields, [], types_of(fields), read_through):
        fields = []
        for index in candidates:
            problem = run_prune(prune, path, [index], [], types_of([index]), read_through)
            if problem:
                print(f"SKIP {label} field {index}: zparq refuses the unfiltered read: {problem}")
            else:
                fields.append(index)
        if not fields:
            print(f"SKIP {label}: zparq refuses the unfiltered read of every candidate field")
            return 0, 0
        if run_prune(prune, path, fields, [], types_of(fields), read_through):
            print(f"SKIP {label}: zparq refuses the unfiltered read of these fields {fields}")
            return 0, 0
    values: dict = {}
    drawn = [Case(rng, path, schema, fields, values) for _ in range(cases)]
    blocks, kept = [], [[] for _ in drawn]
    for batch in read_batches(path, [schema.field(i).name for i in fields]):
        blocks.append(fingerprints(batch))
        for masks, case in zip(kept, drawn):
            masks.append(case.mask(batch))
    failures = 0
    for case, masks in zip(drawn, kept):
        problem = run_prune(prune, path, fields, case.terms, types_of(fields), lambda stream: mismatch(blocks, masks, map(fingerprints, stream)))
        if problem:
            print(f"FAIL {label} {case.terms}: {problem}")
            failures += 1
    if failures == 0:
        print(f"PASS {label} cases={cases} rows={sum(len(block) for block in blocks)}")
    return failures, 1


def row_groups(file: pq.ParquetFile, size: int):
    """The rows of a file as tables of SIZE rows each, the last one shorter, or as one
    empty table. Only one of them is held at a time."""
    held, count = [], 0
    for batch in file.iter_batches(BATCH_ROWS, use_threads=False):
        while count + len(batch) >= size:
            yield pa.Table.from_batches([*held, batch.slice(0, size - count)])
            batch = batch.slice(size - count)
            held, count = [], 0
        if len(batch):
            held.append(batch)
            count += len(batch)
    if held or file.metadata.num_rows == 0:
        yield pa.Table.from_batches(held, file.schema_arrow)


def with_index_pyarrow(source: str, destination: str, page_version: str = "1.0") -> None:
    file = pq.ParquetFile(source, pre_buffer=False)
    size = max(1024, file.metadata.num_rows // 4)
    with pq.ParquetWriter(destination, file.schema_arrow, data_page_size=4096, write_batch_size=64,
                          write_page_index=True, write_statistics=True, data_page_version=page_version) as writer:
        for table in row_groups(file, size):
            writer.write_table(table, row_group_size=size)


def with_index_duckdb(duckdb, source: str, destination: str) -> None:
    # Uncompressed: zparq refuses some SNAPPY pages that DuckDB writes, a decoder
    # finding that the pruning check does not test.
    rows = pq.ParquetFile(source).metadata.num_rows
    connection = duckdb.connect()
    connection.execute("PRAGMA threads=1")
    connection.execute(f"COPY (SELECT * FROM read_parquet('{source}')) TO '{destination}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE {max(1024, rows // 4)})")
    connection.close()


def copyable(path: str, limit: int) -> bool:
    """Whether page-indexed copies are made of a file: see COPY_LIMIT."""
    metadata = pq.read_metadata(path)
    return sum(metadata.row_group(group).total_byte_size for group in range(metadata.num_row_groups)) <= limit


def with_index_zparq(rewrite: str, source: str, destination: str) -> None:
    done = subprocess.run([rewrite, source, destination], capture_output=True, text=True, timeout=600)
    if done.returncode != 0:
        raise RuntimeError(done.stderr.strip() or "zparq-rewrite failed")


TIERS = {"quick": 0, "standard": 1, "full": 2}


def corpus_files(corpus: str, real: str, tier: str, skip: str) -> list:
    """The real-world files of `tier` or smaller, from the corpus table, without the
    comma-separated names in `skip`."""
    left_out = set(filter(None, skip.split(",")))
    with open(corpus, encoding="utf-8") as table:
        lines = [line for line in table.read().splitlines() if line and not line.startswith("#")]
    rows = csv.DictReader(lines, delimiter="\t")
    return [os.path.join(real, row["file"]) for row in rows if TIERS[row["tier"]] <= TIERS[tier] and row["file"] not in left_out]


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
    """Negative controls: a missing match, a foreign row, and rows out of order must each fail."""
    def verdict(returned: list, matching: list) -> str | None:
        # Two blocks of five rows. Row 8 repeats row 2, and only the later one is returned below.
        rows = [0, 1, 2, 3, 4, 5, 6, 7, 2, 9]
        kept = [pa.array([row in matching for row in part]) for part in (rows[:5], rows[5:])]
        blocks = [pl.Series(part, dtype=pl.UInt64) for part in (rows[:5], rows[5:])]
        return mismatch(blocks, kept, [pl.Series([row], dtype=pl.UInt64) for row in returned])

    for name, returned, matching, passes in [
        ("every row", [0, 1, 2, 3, 4, 5, 6, 7, 2, 9], [3, 7], True),
        ("a range that holds every match", [5, 6, 7], [5, 7], True),
        ("no row and no match", [], [], True),
        ("the later of two equal rows", [7, 2, 9], [7, 9], True),
        ("a missing match in a block with rows", [5, 6], [5, 7], False),
        ("a missing match in a block without rows", [5, 6, 7], [3, 7], False),
        ("one of two equal matches missing", [2, 3], [2, 3], False),
        ("a foreign row", [5, 6, 42], [5], False),
        ("rows out of order", [7, 6], [6], False),
    ]:
        if (verdict(returned, matching) is None) != passes:
            print(f"FAIL prune selftest: {name} was {'rejected' if passes else 'accepted'}")
            return 1
    same = fingerprints(pa.record_batch({"a": pa.array([0.0, -0.0, None, float("nan")]), "b": pa.array([1, 1, 1, 1])}))
    if len(set(same.to_list())) != 4:
        print("FAIL prune selftest: two different rows have one hash")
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
    parser.add_argument("--skip", default="", help="comma-separated names of corpus files to leave out")
    parser.add_argument("--copy-limit", type=int, default=COPY_LIMIT, help="bytes of pages, uncompressed, up to which page-indexed copies of a file are made")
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
        files += corpus_files(args.corpus, args.real, args.tier, args.skip)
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
    failures = checked = skipped = unfilterable = 0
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
        if not args.as_written and not copyable(source, args.copy_limit):
            print(f"NOTE {name}: checked as written only, over the size that is copied")
        elif not args.as_written:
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
                try:
                    make(source, destination)
                except Exception as error:  # a writer that refuses the input is reported as skipped
                    print(f"SKIP {name} {label}: {error}")
                    skipped += 1
                    continue
                file_failures, ran = check_variant(args.prune, destination, f"{name} {label}", args.cases, rng)
            finally:
                if os.path.exists(destination):
                    os.remove(destination)
            failures += file_failures
            skipped += 1 - ran
            cases_run += ran
        # A file whose variants all skipped has no checked case, which is not a pass.
        if not cases_run:
            print(f"FAIL {name}: no variant was checked")
            failures += 1
    print(f"{'PASS' if failures == 0 else 'FAIL'} prune checks files={checked} shard={shard}/{shards} failures={failures} skipped={skipped} unfilterable={unfilterable}")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
