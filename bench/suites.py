"""The suites of bench.py: the jobs of a user, their inputs, the tools that do them, and the commands.

A suite is a list of cases. A case has lanes, the columns of its table on a page: tools for most,
settings of zparq for `codecs`. For each lane it gives

    time(lane)       the command that is timed, for `rounds` rounds when the case has its own number
    start(lane)      the command whose time is taken away: the tool's start, or the load of a table,
                     for which the case says that it `loads`
    check(lane, run) the facts that must be the same in every lane, and further numbers for the
                     page. `run` runs commands one after the other and returns their output.
"""

from pathlib import Path
import random
import re

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "tools/bin"
SCRIPTS = ROOT / "tools/peers/py"
ZPARQ = ROOT / "validation/zig-out/fast/bin/zparq-stream"
REAL = (ROOT / "tools/.local/installs/real-data/current").resolve()
WORK = ROOT / "tmp/bench"
SMALL = ROOT / "tests/data/flat_plain.parquet"
PYTHON = [BIN / "peer-python", "-I", "-B"]
CLICKHOUSE = BIN / "clickhouse-local"


class Tool:
    """A reader or writer: its name on a page, its version, its command that streams columns of a
    file as Arrow batches, and its command that writes a table from memory."""

    def __init__(self, title, version, stream, table=None):
        self.title, self.version, self.stream, self.table = title, version, stream, table


def streams(*command):
    """The command of a stream program: every column, or COLUMNS, of every row, or the ROWS "A:B,C:D"."""
    return lambda file, columns=(), rows=None, digest=False: [
        *command, *(["--digest"] if digest else []), *(["--columns", ",".join(columns)] if columns else []), *(["--rows", rows] if rows else []), file]


def clickhouse(file, columns=(), rows=None, digest=False):
    if digest:
        return streams(*PYTHON, SCRIPTS / "clickhouse_stream.py", "--clickhouse", CLICKHOUSE)(file, columns)
    chosen = ", ".join(f"`{name}`" for name in columns) or "*"
    return [CLICKHOUSE, "--max_threads", "1", "--max_parsing_threads", "1", "--input_format_parquet_preserve_order", "1",
            "--input_format_parquet_max_block_size", "65536", "--query", f"SELECT {chosen} FROM file('{file}', Parquet) FORMAT Null"]


def tables(*command):
    """The command of a table program, which loads SOURCE and, with OUT, writes it there."""
    return lambda source, out=None, codec="zstd", level=None: [
        *command, source, *([out] if out else []), "--codec", codec, *(["--level", level] if level is not None else [])]


def pins():
    """The versions that tools/ pins, by their name there."""
    return dict(re.findall(r"^(\w+_VERSION)=(\S+)$", (ROOT / "tools/versions.sh").read_text(), re.M)) | dict(
        re.findall(r"^(\w+)==(\S+)", (ROOT / "tools/python-requirements.txt").read_text(), re.M))


PINS = pins()
WRITER = SCRIPTS / "table_write.py"
TOOLS = {
    "zparq": Tool("zparq", None, streams(ZPARQ), tables(ZPARQ.with_name("zparq-table"))),
    "parquet-rs": Tool("parquet-rs", PINS["PARQUET_RS_VERSION"], streams(BIN / "parquet-rs-stream"), tables(BIN / "parquet-rs-table")),
    "arrow-cpp": Tool("Arrow C++", PINS["PYARROW_VERSION"], streams(BIN / "arrow-cpp-stream")),
    "pyarrow": Tool("PyArrow", PINS["PYARROW_VERSION"], streams(*PYTHON, SCRIPTS / "pyarrow_stream.py"), tables(*PYTHON, WRITER, "pyarrow")),
    "duckdb": Tool("DuckDB", PINS["DUCKDB_VERSION"], streams(*PYTHON, SCRIPTS / "duckdb_stream.py"), tables(*PYTHON, WRITER, "duckdb")),
    "polars": Tool("Polars", PINS["polars"], streams(*PYTHON, SCRIPTS / "polars_stream.py"), tables(*PYTHON, WRITER, "polars")),
    "datafusion": Tool("DataFusion", PINS["datafusion"], streams(*PYTHON, SCRIPTS / "datafusion_stream.py")),
    "clickhouse": Tool("ClickHouse", PINS["CLICKHOUSE_VERSION"], clickhouse),
    "zig-parquet": Tool("zig-parquet", PINS["ZIG_PARQUET_VERSION"], streams(BIN / "zig-parquet-stream")),
}
# zig-parquet fills arrays of 8- and 16-bit integers with 32-bit values, so its values differ in files that have them.
SMALL_INTEGERS = ("zig-parquet",)


def digests(text):
    """The row count and the digest of each field, from the output of a stream program."""
    lines = [line for line in text.splitlines() if line.startswith(("pass ", "FIELD "))]
    return [next(part for part in lines[0].split() if part.startswith("rows=")), *lines[1:]]


class Read:
    """A file, or some of its columns, as Arrow batches of 65,536 rows."""

    loads = False

    def __init__(self, name, about, file, columns=(), without=()):
        self.name, self.about, self.file, self.columns = name, about, REAL / f"{file}.parquet", columns
        self.lanes = [name for name in TOOLS if name not in without]

    def time(self, lane):
        return TOOLS[lane].stream(self.file, self.columns)

    def start(self, lane):
        return TOOLS[lane].stream(SMALL)

    def check(self, lane, run):
        return digests(run(TOOLS[lane].stream(self.file, self.columns, digest=True))), {}


class Growth(Read):
    """One table at another size, for the memory, which one round shows. `validation/run.sh peers
    --tier full` compares the values of these files: digests of 60 million rows take minutes."""

    rounds = 1

    def check(self, lane, run):
        return [], {}


class Rows:
    """Some rows of a table by their position, from a file with a page index, by the readers that can seek."""

    loads = False
    lanes = ["zparq", "parquet-rs", "pyarrow", "duckdb", "polars"]

    def __init__(self, name, about, table, rows):
        self.name, self.about, self.rows = name, about, rows
        self.source, self.file = REAL / f"{table}.parquet", WORK / "input" / f"{table}.parquet"

    def prepare(self, run):
        if not self.file.exists():
            self.file.parent.mkdir(exist_ok=True)
            run(TOOLS["zparq"].table(self.source, self.file, level=3), ["true"])

    def time(self, lane):
        return TOOLS[lane].stream(self.file, rows=self.rows)

    def start(self, lane):
        return TOOLS[lane].stream(SMALL)

    def check(self, lane, run):
        return digests(run(TOOLS[lane].stream(self.file, rows=self.rows, digest=True))), {}


def scattered(count, total):
    """COUNT single rows of TOTAL, the same in every run."""
    return ",".join(f"{row}:{row + 1}" for row in sorted(random.Random(1).sample(range(total), count)))


class Write:
    """A table from memory to a file, with Zstd at level 3 and each writer's defaults otherwise."""

    loads = True
    lanes = [name for name, tool in TOOLS.items() if tool.table]

    def __init__(self, name, about, file):
        self.name, self.about, self.file = name, about, REAL / f"{file}.parquet"

    def out(self, lane):
        return WORK / f"{self.name}-{lane}.parquet"

    def time(self, lane):
        return TOOLS[lane].table(self.file, self.out(lane), level=3)

    def start(self, lane):
        return TOOLS[lane].table(self.file)

    def check(self, lane, run):
        return written(run(self.time(lane), TOOLS["zparq"].stream(self.out(lane), digest=True)))


def written(text):
    """The digests of a file that was read back, its size, and the memory that the write added."""
    numbers = dict(part.split("=") for part in text.splitlines()[0].split())
    return digests(text), {"bytes": int(numbers["bytes"]), "added_mib": round(int(numbers["added_kib"]) / 1024, 1)}


class Codec:
    """One table under every codec of zparq, and with the encodings `auto`: the write from memory, or the read of the file."""

    lanes = ["uncompressed", "snappy", "lz4_raw", "gzip", "zstd-1", "zstd-3", "zstd-9", "brotli-4", "zstd-3-auto"]

    def __init__(self, name, about, file, reads):
        self.name, self.about, self.file, self.reads = name, about, REAL / f"{file}.parquet", reads
        self.loads = not reads

    def write(self, lane):
        codec, level, auto = [*lane.split("-"), None, None][:3]
        command = TOOLS["zparq"].table(self.file, WORK / f"{self.file.stem}-{lane}.parquet", codec, level)
        return [*command, "--auto-encodings"] if auto else command

    def time(self, lane):
        return TOOLS["zparq"].stream(self.write(lane)[2]) if self.reads else self.write(lane)

    def start(self, lane):
        return TOOLS["zparq"].stream(SMALL) if self.reads else TOOLS["zparq"].table(self.file)

    def check(self, lane, run):
        return written(run(self.write(lane), TOOLS["zparq"].stream(self.write(lane)[2], digest=True)))


TAXI = ("3.0 million rows of 19 columns, mostly numbers", "yellow_tripdata_2024-01")
ORDERS = ("600,000 order lines, numbers and text", "lineitem_sf0_1_duckdb")
REVIEWS = ("25,000 film reviews, long text", "imdb_train")
EVENTS = ("1 million rows with lists and structs", "events-nested-1m")

SUITES = {
    "read": ("Read a whole file", [
        Read("taxi", "3.0 million rows of 19 columns, mostly numbers, Zstd", "yellow_tripdata_2024-01"),
        Read("taxi-2023", "3.3 million rows of the same columns in one row group, Zstd", "yellow_tripdata_2023-06"),
        Read("clicks-1", "1 million rows of 105 columns, Snappy", "hits_1", without=SMALL_INTEGERS),
        Read("clicks-2", "1 million rows of 105 columns, Snappy", "hits_2", without=SMALL_INTEGERS),
        Read("clicks-3", "1 million rows of 105 columns, Snappy", "hits_3", without=SMALL_INTEGERS),
        Read("clicks-6m", "6 million rows, those of clicks-1 six times, Snappy", "hits_1x6", without=SMALL_INTEGERS),
        Read("orders-duckdb", "6 million order lines, written by DuckDB, Snappy", "lineitem_sf1_duckdb"),
        Read("orders-pyarrow", "6 million order lines, written by PyArrow, Snappy", "lineitem_sf1_pyarrow"),
    ]),
    "columns": ("Read three columns of a file", [
        Read("taxi", "a time, a distance, and a fare of 19 columns, 3.0 million rows", "yellow_tripdata_2024-01", ("tpep_pickup_datetime", "trip_distance", "fare_amount")),
        Read("clicks", "an id, a time, and a text of 105 columns, 6 million rows", "hits_1x6", ("WatchID", "EventTime", "URL")),
        Read("orders", "a price, a discount, and a date of 16 columns, 6 million rows", "lineitem_sf1_pyarrow", ("l_extendedprice", "l_discount", "l_shipdate")),
    ]),
    "rows": ("Read rows by their position", [
        Rows("100 scattered", "single rows of 6 million order lines, all 16 columns, which touch one page in eight", "lineitem_sf1_pyarrow", scattered(100, 6_001_215)),
        Rows("1,000 scattered", "the same, which touch three pages in four", "lineitem_sf1_pyarrow", scattered(1000, 6_001_215)),
        Rows("a run of 100,000", "rows that follow each other, of the same file", "lineitem_sf1_pyarrow", "3000000:3100000"),
    ]),
    "growth": ("Read a table of another size", [
        Growth("600,000 rows", "order lines at scale 0.1, written by DuckDB", "lineitem_sf0_1_duckdb"),
        Growth("6 million rows", "the same at scale 1", "lineitem_sf1_duckdb"),
        Growth("60 million rows", "the same at scale 10", "lineitem_sf10_duckdb"),
    ]),
    "write": ("Write a table", [Write("taxi", *TAXI), Write("orders", *ORDERS), Write("reviews", *REVIEWS), Write("events", *EVENTS)]),
    "codecs": ("Choose a codec", [Codec(f"{name}-{job}", *table, job == "read") for name, table in
                                  (("taxi", TAXI), ("orders", ORDERS), ("reviews", REVIEWS), ("events", EVENTS)) for job in ("write", "read")]),
}
