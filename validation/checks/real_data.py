"""Checks of real-world files, for `validation/run.sh real`.

Each file is streamed with the default options of the default reader, through
`zarrow-stream` (validation/adapters/stream.zig), and compared with PyArrow.
The expected outcome of each file, and the bounds that apply once it streams,
are in validation/real/expected.tsv.

    peer-python -I -B real_data.py values   --zarrow BIN --corpus TSV --tier T --expected TSV --real DIR
    peer-python -I -B real_data.py memory   --zarrow BIN --corpus TSV --tier T --expected TSV --real DIR
    peer-python -I -B real_data.py time     --zarrow BIN --corpus TSV --tier T --expected TSV --real DIR --fixture FILE [--rounds N]
    peer-python -I -B real_data.py selftest --zarrow BIN --fixtures DIR
    peer-python -I -B real_data.py pyarrow-stream [--repeat N] FILE
    peer-python -I -B real_data.py dictionary-values --zarrow BIN --corpus TSV --tier T --expected TSV --real DIR
    peer-python -I -B real_data.py dictionary-cost   --zarrow BIN --corpus TSV --tier T --expected TSV --real DIR --fixture FILE [--rounds N]
    peer-python -I -B real_data.py pyarrow-dictionary-stream [--indices LIST] FILE
    peer-python -I -B real_data.py view-values --zarrow BIN --corpus TSV --tier T --expected TSV --real DIR

`pyarrow-stream` is the PyArrow side of the memory and time stages: one
thread, iter_batches at 65,536 rows, every exported buffer read. With
--repeat N it reads the file N times and reports the last.
`pyarrow-dictionary-stream` is the same stream with the listed fields read as
dictionaries (`read_dictionary`), which is the PyArrow side of the dictionary
stages.

Dictionary output: the stream's byte-array fields, exported as dictionaries, must
have the digests of PyArrow's read_dictionary values, decoded. Their peak and
time are compared with PyArrow's dictionary read, under the same bound and
startup removal as the other stages.

View output: the stream's byte-array fields, exported as binary or utf-8 view
arrays, must have the digests of PyArrow's plain values, the same as the plain
stream. The view arrays are read through the Arrow C stream by PyArrow and DuckDB
in the interop check.

Values: the digests of each field (validity, lengths, values; see the header of
stream.zig) must be equal to PyArrow's. The digests do not depend on batch
boundaries, so the two streams need not be cut the same way.

Memory: the peak of the process (VmHWM) must stay under a bound computed from
the file's layout and the memory formula of docs/api.md, and the RSS of the last
quarter of the run must not exceed the first quarter's by more than the slack.
The peak must also be under the recorded multiple of PyArrow's peak.

Time: each reader's startup, measured on a small fixture, is subtracted from
its runs. A sample streams the file as many times as make the faster reader's
sample about half a second (the same count for both readers, with --repeat),
and the per-stream time is the sample's time after startup, divided by that
count. The runs alternate between the two readers, and the median ratio must be
under the recorded bound.
"""

import argparse
import ctypes
import hashlib
import mmap
import os
from pathlib import Path
import statistics
import struct
import subprocess
import sys
import tempfile
import time
import zlib

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

BATCH_ROWS = 65_536
MIB = 1 << 20
# The default limits of docs/api.md: the decode budget, the output per batch,
# the header buffer of each leaf. SLACK covers what the formula leaves outside
# its bound: allocator overhead, the libzstd state, and the process itself.
DECODE_BUDGET = 64 * MIB
OUTPUT_BUDGET = 8 * MIB
HEADER_BUDGET = 64 * 1024
# Per selected leaf, the stream's own state: the Leaf of record_batch.zig (its
# PageReader, 1,280 bytes, and its two 200-byte batches) and the 24-byte view.
LEAF_STATE = 1744
SLACK = 32 * MIB
FLAT_MIN_GROUPS = 8
# The reader's goal: at least twice as fast as PyArrow, in a fraction of its peak.
TARGET_TIME = 0.5
TARGET_PEAK = 0.5
# A timed sample streams its file as many times as make about SAMPLE_SECONDS,
# so the startup each sample carries is small against it.
SAMPLE_SECONDS = 0.5
MAX_REPEAT = 4096
MIN_SINGLE_SECONDS = 0.001
STARTUP_RUNS = 3
TIERS = ["quick", "standard", "full"]
TIMEOUT = 1800
FIXTURES = ["flat_plain", "snappy_v1", "gzip_v1", "zstd_v1", "byte_stream_split", "delta_byte_array"]


class Failure(Exception):
    pass


# --- zarrow: the adapter's outcome and digests -------------------------------

# Every zarrow process this module starts runs with two glibc tunables: its large
# page bodies are fresh allocations, so huge pages cut their fault cost, and a
# 32 MiB mmap threshold serves bodies below it from the heap, which keeps freed
# memory for the next page instead of unmapping it (validation/README.md). The
# peers' environments are not changed.
ALLOCATOR_TUNABLES = "glibc.malloc.hugetlb=1:glibc.malloc.mmap_threshold=33554432"


def zarrow_env():
    """The environment of a zarrow process: this one's, with the allocator tunables
    appended to any GLIBC_TUNABLES already set."""
    tunables = os.environ.get("GLIBC_TUNABLES")
    value = f"{tunables}:{ALLOCATOR_TUNABLES}" if tunables else ALLOCATOR_TUNABLES
    return {**os.environ, "GLIBC_TUNABLES": value}


ZARROW_ENV = zarrow_env()


def zarrow_run(binary, path, digest=False):
    argv = [str(binary)] + (["--digest"] if digest else []) + [str(path)]
    proc = subprocess.run(argv, capture_output=True, text=True, timeout=TIMEOUT, env=ZARROW_ENV)
    if proc.returncode != 0:
        raise Failure(f"zarrow-stream exited {proc.returncode}: {proc.stderr.strip()[-300:]}")
    lines = proc.stdout.splitlines()
    head = lines[0] if lines else ""
    if head.startswith("refused "):
        return "refused:" + head.split(" ", 1)[1], None
    if not head.startswith("pass "):
        raise Failure(f"unexpected output: {head[:200]!r}")
    fields = None
    if digest:
        fields = [parse_field(line) for line in lines[1:]]
    return "pass", fields


def zarrow_rows(binary, path):
    """The row count of a stream that passes, from its outcome line."""
    proc = subprocess.run([str(binary), str(path)], capture_output=True, text=True, timeout=TIMEOUT, env=ZARROW_ENV)
    head = proc.stdout.splitlines()[0] if proc.stdout else ""
    for field in head.split():
        if field.startswith("rows="):
            return int(field[5:])
    raise Failure(f"no row count in {head[:120]!r}")


def parse_field(line):
    parts = line.split(" ")
    if parts[0] != "FIELD" or len(parts) < 8:
        raise Failure(f"unexpected field line: {line[:200]!r}")
    index, name = int(parts[1]), " ".join(parts[2:-5])
    rows, nulls, validity, lengths, values = parts[-5:]
    return index, name, int(rows), int(nulls), validity, lengths, values


# --- PyArrow: the same digests from its batches ------------------------------


def _view(buffer, size):
    if buffer is None or size == 0:
        return b""
    return memoryview(buffer)[:size]


def canonical(value, sink):
    """The canonical form of stream.zig for one value of a nested or flat field:
    N for null, T or F, i<decimal>; for integers, d<hex bits>; for floats,
    s<length>:<bytes> for strings, {...} for structs and map entries, and
    [<count>:...] for lists and maps."""
    if value is None:
        sink.update(b"N")
    elif isinstance(value, bool):
        sink.update(b"T" if value else b"F")
    elif isinstance(value, int):
        sink.update(b"i%d;" % value)
    elif isinstance(value, float):
        sink.update(b"d%016x;" % struct.unpack("<Q", struct.pack("<d", value))[0])
    elif isinstance(value, str):
        data = value.encode()
        sink.update(b"s%d:" % len(data) + data)
    elif isinstance(value, bytes):
        sink.update(b"s%d:" % len(value) + value)
    elif isinstance(value, dict):
        sink.update(b"{")
        for item in value.values():
            canonical(item, sink)
        sink.update(b"}")
    elif isinstance(value, tuple):
        sink.update(b"{")
        for item in value:
            canonical(item, sink)
        sink.update(b"}")
    elif isinstance(value, list):
        sink.update(b"[%d:" % len(value))
        for item in value:
            canonical(item, sink)
        sink.update(b"]")
    else:
        raise Failure(f"no canonical form for {type(value).__name__}")


class Column:
    def __init__(self, name):
        self.name = name
        self.validity = hashlib.sha256()
        self.lengths = hashlib.sha256()
        self.values = hashlib.sha256()
        self.rows = 0
        self.nulls = 0

    def add(self, array):
        rows = len(array)
        valid = pc.is_valid(array)
        self.validity.update(_view(pc.cast(valid, pa.uint8()).buffers()[1], rows))
        self.rows += rows
        self.nulls += array.null_count
        if pa.types.is_nested(array.type):
            # Every row, null rows included, in its canonical form; the validity above covers the nulls.
            for value in array.to_pylist():
                canonical(value, self.values)
            return
        present = pc.filter(array, valid)
        # Large offsets carry the same values; zarrow reads 32-bit offsets.
        if pa.types.is_large_string(present.type):
            present = present.cast(pa.string())
        elif pa.types.is_large_binary(present.type):
            present = present.cast(pa.binary())
        count = len(present)
        kind = present.type
        if pa.types.is_boolean(kind):
            self.values.update(_view(pc.cast(present, pa.uint8()).buffers()[1], count))
        elif pa.types.is_string(kind) or pa.types.is_binary(kind):
            lengths = pc.cast(pc.binary_length(present), pa.uint32())
            self.lengths.update(_view(lengths.buffers()[1], 4 * count))
            total = int(pc.sum(lengths).as_py() or 0)
            self.values.update(_view(present.buffers()[2], total))
        elif pa.types.is_dictionary(kind) or pa.types.is_nested(kind) or kind.bit_width % 8:
            raise Failure(f"no digest for the type {kind} of {self.name}")
        else:
            self.values.update(_view(present.buffers()[1], count * (kind.bit_width // 8)))

    def key(self, index):
        return (index, self.name, self.rows, self.nulls, self.validity.hexdigest(), self.lengths.hexdigest(), self.values.hexdigest())


def pyarrow_fields(path):
    reader = pq.ParquetFile(path)
    columns = [Column(name) for name in reader.schema_arrow.names]
    for batch in reader.iter_batches(batch_size=BATCH_ROWS, use_threads=False):
        for column, array in zip(columns, batch.columns):
            column.add(array)
    return [column.key(index) for index, column in enumerate(columns)]


def compare_fields(zarrow, pyarrow):
    if len(zarrow) != len(pyarrow):
        return f"{len(zarrow)} fields, PyArrow has {len(pyarrow)}"
    for ours, theirs in zip(zarrow, pyarrow):
        if ours != theirs:
            return f"field {theirs[1]!r}: zarrow {ours[2:]}, PyArrow {theirs[2:]}"
    return None


# --- layout: what the memory bound is computed from --------------------------


def _varint(buf, p):
    shift = result = 0
    while True:
        byte = buf[p]
        p += 1
        result |= (byte & 0x7F) << shift
        shift += 7
        if not byte & 0x80:
            return result, p


def _zigzag(value):
    return (value >> 1) ^ -(value & 1)


def _thrift_value(buf, p, kind):
    if kind in (1, 2):
        return kind == 1, p
    if kind == 3:
        return buf[p], p + 1
    if kind in (4, 5, 6):
        value, p = _varint(buf, p)
        return _zigzag(value), p
    if kind == 7:
        return None, p + 8
    if kind == 8:
        size, p = _varint(buf, p)
        return bytes(buf[p:p + size]), p + size
    if kind in (9, 10):
        header = buf[p]
        p += 1
        size, element = header >> 4, header & 0x0F
        if size == 15:
            size, p = _varint(buf, p)
        items = []
        for _ in range(size):
            item, p = _thrift_value(buf, p, element)
            items.append(item)
        return items, p
    if kind == 12:
        return _thrift_struct(buf, p)
    raise Failure(f"unknown thrift type {kind}")


def _thrift_struct(buf, p):
    fields, last = {}, 0
    while True:
        header = buf[p]
        p += 1
        if header == 0:
            return fields, p
        kind, delta = header & 0x0F, header >> 4
        if delta:
            field_id = last + delta
        else:
            raw, p = _varint(buf, p)
            field_id = _zigzag(raw)
        last = field_id
        value, p = _thrift_value(buf, p, kind)
        fields[field_id] = value


def read_page_header(handle, position):
    """The PageHeader at POSITION: its fields and its length in bytes."""
    window = 512
    while True:
        handle.seek(position)
        buf = handle.read(window)
        try:
            fields, end = _thrift_struct(buf, 0)
            return fields, end
        except IndexError:
            if len(buf) < window or window >= HEADER_BUDGET:
                raise Failure(f"page header at {position} does not fit {window} bytes")
            window *= 2


class Layout:
    def __init__(self, path, binary):
        metadata = pq.ParquetFile(path).metadata
        self.rows = metadata.num_rows
        self.groups = metadata.num_row_groups
        self.leaves = metadata.num_columns
        self.largest = [0] * self.leaves
        # F is the parsed footer, which zarrow-stream reports; its bytes are smaller.
        report = subprocess.run(
            [str(binary), "--footer", str(path)], capture_output=True, text=True, timeout=TIMEOUT, env=ZARROW_ENV
        )
        fields = dict(part.split("=") for part in report.stdout.split())
        if report.returncode or "parsed_bytes" not in fields:
            raise Failure(f"no footer report for {path.name}: {report.stdout.strip()[:120]!r}")
        self.footer = int(fields["parsed_bytes"])
        with open(path, "rb") as handle:
            for group in range(self.groups):
                row_group = metadata.row_group(group)
                for leaf in range(self.leaves):
                    column = row_group.column(leaf)
                    start = column.dictionary_page_offset if column.has_dictionary_page else column.data_page_offset
                    end = start + column.total_compressed_size
                    position = start
                    while position < end:
                        header, consumed = read_page_header(handle, position)
                        stored = header[3]
                        self.largest[leaf] = max(self.largest[leaf], stored)
                        position += consumed + stored
        self.stored = sum(self.largest)

    def bound(self):
        """The peak RSS bound of docs/api.md under the default limits: the parsed
        footer (F), the stored pages (S) and headers (H) of every leaf, the
        per-leaf stream state (L), the decode and output budgets, and the slack."""
        return (
            self.footer
            + self.stored
            + self.leaves * (HEADER_BUDGET + LEAF_STATE)
            + DECODE_BUDGET
            + OUTPUT_BUDGET
            + SLACK
        )


# --- sampled runs --------------------------------------------------------------


class Sampled:
    def __init__(self, returncode, wall, peak_kib, rss_kib, output):
        self.returncode = returncode
        self.wall = wall
        self.peak_kib = peak_kib
        self.rss_kib = rss_kib
        self.output = output

    def growth_kib(self):
        """The last quarter's highest RSS over the first quarter's highest."""
        quarter = len(self.rss_kib) // 4
        if quarter == 0:
            return 0
        return max(self.rss_kib[-quarter:]) - max(self.rss_kib[:quarter])


def _sample(pid, marker):
    """RSS and high-water mark of PID, or None before it runs MARKER: a forked
    child shows its parent's memory until it execs, and the kernel's rusage
    of a child carries that parent's high-water mark too."""
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as handle:
            if handle.read() != marker:
                return None
        with open(f"/proc/{pid}/status") as handle:
            text = handle.read()
    except FileNotFoundError:
        return None
    fields = {line.split(":")[0]: int(line.split()[1]) for line in text.splitlines() if line.startswith(("VmRSS:", "VmHWM:"))}
    return fields.get("VmRSS", 0), fields.get("VmHWM", 0)


def sampled(argv, interval=0.005, env=None):
    """Runs ARGV with environment ENV (the caller's when None) and samples its RSS
    every INTERVAL seconds once it runs. The peak is the highest kernel
    high-water mark seen, which only ever rises."""
    start = time.perf_counter()
    marker = b"".join(os.fsencode(part) + b"\0" for part in argv)
    rss, peak = [], 0
    with tempfile.TemporaryFile() as output:
        proc = subprocess.Popen(argv, stdout=output, stderr=subprocess.STDOUT, env=env)
        while True:
            done, status, _ = os.wait4(proc.pid, os.WNOHANG)
            if done:
                break
            sample = _sample(proc.pid, marker)
            if sample:
                rss.append(sample[0])
                peak = max(peak, sample[1])
            time.sleep(interval)
        proc.returncode = os.waitstatus_to_exitcode(status)
        wall = time.perf_counter() - start
        output.seek(0)
        text = output.read().decode(errors="replace")
    return Sampled(proc.returncode, wall, max([peak] + rss), rss, text)


def timed(argv, env=None):
    start = time.perf_counter()
    proc = subprocess.run(argv, capture_output=True, text=True, timeout=TIMEOUT, env=env)
    return time.perf_counter() - start, proc


# --- stages ---------------------------------------------------------------------


def _fmt(value):
    return "-" if value is None else f"{value:.2f}"


def _bound(text):
    """A recorded bound, or None for "-": the file is not checked against it."""
    return None if text == "-" else float(text)


def selected_rows(args):
    """The recorded rows of the corpus files in the tier, in corpus order, and
    the tier's files that have no recorded row."""
    tiers = {}
    for line in Path(args.corpus).read_text().splitlines():
        if line.startswith("#") or line.startswith("file\t") or not line.strip():
            continue
        fields = line.split("\t")
        tiers[fields[0]] = fields[3]
    table = {}
    for line in Path(args.expected).read_text().splitlines():
        if not line.strip() or line.startswith("#"):
            continue
        name, values, peak, seconds, *_ = line.split("\t")
        table[name] = (values, _bound(peak), _bound(seconds))
    chosen = set(TIERS[: TIERS.index(args.tier) + 1])
    wanted = [name for name, tier in tiers.items() if tier in chosen]
    rows = {name: table[name] for name in wanted if name in table}
    return rows, [name for name in wanted if name not in table]


def stage_values(args):
    problems = checks = 0
    rows, missing = selected_rows(args)
    for name in missing:
        problems += 1
        print(f"FAIL {name}: no recorded outcome in {args.expected}")
    for name, (expected, _, _) in rows.items():
        path = Path(args.real, name)
        try:
            if expected == "pass-rows":
                # The stream reads, but the digests cover flat fields only: the
                # row count is compared, and the nested values are not yet.
                outcome, _ = zarrow_run(args.zarrow, path)
                if outcome != "pass":
                    raise Failure(f"outcome {outcome}, recorded {expected}")
                ours = zarrow_rows(args.zarrow, path)
                theirs = pq.ParquetFile(path).metadata.num_rows
                if ours != theirs:
                    raise Failure(f"{ours} rows, PyArrow {theirs}")
                print(f"PASS {name}: {ours} rows equal to PyArrow's; nested values not digested")
                checks += 1
                continue
            outcome, fields = zarrow_run(args.zarrow, path, digest=True)
            if outcome != expected:
                raise Failure(f"outcome {outcome}, recorded {expected}")
            if outcome == "pass":
                problem = compare_fields(fields, pyarrow_fields(path))
                if problem:
                    raise Failure(problem)
                print(f"PASS {name}: {len(fields)} fields, digests equal to PyArrow's")
            else:
                print(f"PASS {name}: {outcome} as recorded")
            checks += 1
        except Failure as error:
            problems += 1
            print(f"FAIL {name}: {error}")
    print(f"checks={checks} failures={problems}")
    return 1 if problems else 0


def stage_memory(args):
    problems = checks = 0
    rows, missing = selected_rows(args)
    for name in missing:
        problems += 1
        print(f"FAIL {name}: no recorded outcome in {args.expected}")
    for name, (expected, peak_ratio, _) in rows.items():
        path = Path(args.real, name)
        try:
            outcome, _ = zarrow_run(args.zarrow, path)
            if outcome != ("pass" if expected.startswith("pass") else expected):
                raise Failure(f"outcome {outcome}, recorded {expected}")
            if outcome != "pass":
                print(f"PASS {name}: {outcome} as recorded; memory not measured")
                checks += 1
                continue
            layout = Layout(path, args.zarrow)
            bound = layout.bound()
            ours = sampled([args.zarrow, str(path)], env=ZARROW_ENV)
            theirs = sampled([sys.executable, "-I", "-B", __file__, "pyarrow-stream", str(path)])
            if ours.returncode or theirs.returncode:
                raise Failure(f"exit {ours.returncode} zarrow, {theirs.returncode} PyArrow")
            if not ours.rss_kib or not theirs.rss_kib:
                # A run that ends before its first sample has no peak to compare; the table
                # records "-" for such a file, and only then does it pass.
                if peak_ratio is None:
                    print(f"PASS {name}: too short to sample its peak")
                    checks += 1
                    continue
                raise Failure("a run ended before its first sample; the peak is not measured")
            if ours.peak_kib * 1024 > bound:
                raise Failure(f"peak {ours.peak_kib // 1024} MiB over the bound {bound // MIB} MiB")
            # Flatness is claimed for long streams only: a file of a few row
            # groups has a first quarter that is not yet in its steady state.
            if layout.groups >= FLAT_MIN_GROUPS and ours.growth_kib() * 1024 > SLACK:
                raise Failure(f"RSS grew {ours.growth_kib() // 1024} MiB from the first to the last quarter")
            ratio = ours.peak_kib / theirs.peak_kib
            if peak_ratio is not None and ratio > peak_ratio:
                raise Failure(f"peak ratio {ratio:.2f} over the recorded {peak_ratio:.2f}")
            print(
                f"PASS {name}: peak {ours.peak_kib // 1024} MiB (bound {bound // MIB}, PyArrow {theirs.peak_kib // 1024}), "
                f"ratio {ratio:.2f} (max {_fmt(peak_ratio)}, {ratio / TARGET_PEAK:.1f}x the {TARGET_PEAK:.2f} target), "
                f"growth {ours.growth_kib() // 1024} MiB"
            )
            checks += 1
        except Failure as error:
            problems += 1
            print(f"FAIL {name}: {error}")
    print(f"checks={checks} failures={problems}")
    return 1 if problems else 0


def startup_seconds(argv, env=None):
    return statistics.median(timed(argv, env)[0] for _ in range(STARTUP_RUNS))


def repeat_count(zarrow, path, zarrow_startup, python_startup):
    """The streams per timed sample, the same for both readers. One stream of
    each reader, with its startup removed, is timed; the faster one sets the
    count, so that both readers' samples last about SAMPLE_SECONDS. The count
    only sets the length of a sample: the per-stream ratio does not depend on it."""
    ours = timed([str(zarrow), str(path)], ZARROW_ENV)[0] - zarrow_startup
    theirs = timed([sys.executable, "-I", "-B", __file__, "pyarrow-stream", str(path)])[0] - python_startup
    single = max(min(ours, theirs), MIN_SINGLE_SECONDS)
    return min(MAX_REPEAT, max(1, round(SAMPLE_SECONDS / single)))


def stage_time(args):
    problems = checks = 0
    zarrow_startup = startup_seconds([str(args.zarrow), str(args.fixture)], ZARROW_ENV)
    python_startup = startup_seconds([sys.executable, "-I", "-B", __file__, "pyarrow-stream", str(args.fixture)])
    rows, missing = selected_rows(args)
    for name in missing:
        problems += 1
        print(f"FAIL {name}: no recorded outcome in {args.expected}")
    for name, (expected, _, seconds_ratio) in rows.items():
        path = Path(args.real, name)
        try:
            outcome, _ = zarrow_run(args.zarrow, path)
            if outcome != ("pass" if expected.startswith("pass") else expected):
                raise Failure(f"outcome {outcome}, recorded {expected}")
            if outcome != "pass":
                print(f"PASS {name}: {outcome} as recorded; time not measured")
                checks += 1
                continue
            if seconds_ratio is None:
                print(f"PASS {name}: no time bound; not timed")
                checks += 1
                continue
            repeats = repeat_count(args.zarrow, path, zarrow_startup, python_startup)
            ours, theirs = [], []
            for round_ in range(args.rounds):
                order = ["zarrow", "pyarrow"] if round_ % 2 == 0 else ["pyarrow", "zarrow"]
                for reader in order:
                    if reader == "zarrow":
                        wall, proc = timed([str(args.zarrow), "--repeat", str(repeats), str(path)], ZARROW_ENV)
                        if proc.returncode or not proc.stdout.startswith("pass "):
                            raise Failure(f"zarrow-stream failed in round {round_}")
                        ours.append((wall - zarrow_startup) / repeats)
                    else:
                        wall, proc = timed(
                            [sys.executable, "-I", "-B", __file__, "pyarrow-stream", "--repeat", str(repeats), str(path)]
                        )
                        if proc.returncode:
                            raise Failure(f"pyarrow-stream failed in round {round_}")
                        theirs.append((wall - python_startup) / repeats)
            ratio = statistics.median(ours) / statistics.median(theirs)
            if ratio > seconds_ratio and not args.report_only:
                raise Failure(f"time ratio {ratio:.2f} over the recorded {seconds_ratio:.2f}")
            if ratio > seconds_ratio:
                # A report-only run shows the ratio and leaves the bound to the timed
                # stage that enforces it; the run still passes.
                print(
                    f"OVER {name}: median {statistics.median(ours):.4f} s against PyArrow {statistics.median(theirs):.4f} s "
                    f"per stream, ratio {ratio:.3f} over the bound {seconds_ratio:.2f} (report only)"
                )
                checks += 1
                continue
            print(
                f"PASS {name}: median {statistics.median(ours):.4f} s against PyArrow {statistics.median(theirs):.4f} s "
                f"per stream (startup removed, {repeats} per sample), ratio {ratio:.3f} "
                f"(max {seconds_ratio:.2f}, {ratio / TARGET_TIME:.1f}x the {TARGET_TIME:.2f} target)"
            )
            checks += 1
        except Failure as error:
            problems += 1
            print(f"FAIL {name}: {error}")
    print(f"checks={checks} failures={problems}")
    return 1 if problems else 0


def residency(path):
    """The resident pages of PATH and its page count: mincore over a read-only
    mapping, which reports the pages held in the page cache."""
    libc = ctypes.CDLL(None, use_errno=True)
    libc.mmap.restype = ctypes.c_void_p
    libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_long]
    libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p]
    libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
    size = os.path.getsize(path)
    pages = -(-size // os.sysconf("SC_PAGE_SIZE"))
    descriptor = os.open(path, os.O_RDONLY)
    try:
        address = libc.mmap(None, size, mmap.PROT_READ, mmap.MAP_SHARED, descriptor, 0)
        if address is None or address == 2**64 - 1:
            raise OSError(ctypes.get_errno(), "mmap failed")
        vector = (ctypes.c_ubyte * pages)()
        if libc.mincore(address, size, vector) != 0:
            raise OSError(ctypes.get_errno(), "mincore failed")
        libc.munmap(address, size)
    finally:
        os.close(descriptor)
    return sum(byte & 1 for byte in vector), pages


def drop_cache(path):
    """Asks the kernel to drop the clean pages of PATH from the page cache."""
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.posix_fadvise(descriptor, 0, 0, os.POSIX_FADV_DONTNEED)
    finally:
        os.close(descriptor)


def corpus_tiers(path):
    tiers = {}
    for line in Path(path).read_text().splitlines():
        if line.startswith("#") or line.startswith("file\t") or not line.strip():
            continue
        fields = line.split("\t")
        tiers[fields[0]] = fields[3]
    return tiers


def stage_cold(args):
    """Full tier only: each file read after its pages are dropped, alternating
    the two readers, with the residency checked before and after every run."""
    tiers = corpus_tiers(args.corpus)
    bounds = {}
    for line in Path(args.expected).read_text().splitlines():
        if not line.strip() or line.startswith("#"):
            continue
        fields = line.split("\t")
        if len(fields) > 4 and fields[4] != "-" and tiers.get(fields[0]) == "full":
            bounds[fields[0]] = float(fields[4])
    problems = checks = 0
    for name, bound in bounds.items():
        path = Path(args.real, name)
        try:
            outcome, _ = zarrow_run(args.zarrow, path)
            if outcome != "pass":
                print(f"PASS {name}: {outcome} under the default options; cold not measured")
                checks += 1
                continue
            ours, theirs = [], []
            for round_ in range(args.rounds):
                order = ["zarrow", "pyarrow"] if round_ % 2 == 0 else ["pyarrow", "zarrow"]
                for reader in order:
                    drop_cache(path)
                    cold_pages, total = residency(path)
                    if cold_pages * 100 > total:
                        raise Failure(f"{cold_pages} of {total} pages still resident after the drop")
                    argv = (
                        [str(args.zarrow), str(path)]
                        if reader == "zarrow"
                        else [sys.executable, "-I", "-B", __file__, "pyarrow-stream", str(path)]
                    )
                    wall, proc = timed(argv, ZARROW_ENV if reader == "zarrow" else None)
                    if proc.returncode or (reader == "zarrow" and not proc.stdout.startswith("pass ")):
                        raise Failure(f"{reader} failed in round {round_}")
                    warm_pages = residency(path)[0]
                    if warm_pages * 2 < total:
                        raise Failure(f"only {warm_pages} of {total} pages resident after {reader}")
                    (ours if reader == "zarrow" else theirs).append(wall)
            ratio = statistics.median(ours) / statistics.median(theirs)
            if ratio > bound:
                raise Failure(f"cold time ratio {ratio:.2f} over the recorded {bound:.2f}")
            print(
                f"PASS {name}: cold median {statistics.median(ours):.2f} s against PyArrow "
                f"{statistics.median(theirs):.2f} s, ratio {ratio:.2f} (max {bound:.2f}, "
                f"{ratio / TARGET_TIME:.1f}x the {TARGET_TIME:.2f} target)"
            )
            checks += 1
        except Failure as error:
            problems += 1
            print(f"FAIL {name}: {error}")
    print(f"checks={checks} failures={problems}")
    return 1 if problems else 0


def stage_selftest(args):
    """Negative controls and agreement on small fixtures, which the default
    reader reads: the digests of the two readers agree, and a changed digest,
    a changed null count, and a changed value are each reported."""
    problems = 0
    for name in FIXTURES:
        path = Path(args.fixtures, name + ".parquet")
        try:
            outcome, fields = zarrow_run(args.zarrow, path, digest=True)
            if outcome != "pass":
                raise Failure(f"outcome {outcome}")
            theirs = pyarrow_fields(path)
            problem = compare_fields(fields, theirs)
            if problem:
                raise Failure(problem)
            if not Layout(path, args.zarrow).leaves:
                raise Failure("layout found no leaves")
            tampered = list(theirs)
            index, field_name, rows, nulls, validity, lengths, values = tampered[-1]
            tampered[-1] = (index, field_name, rows, nulls, validity, lengths, values[:-1] + ("1" if values[-1] == "0" else "0"))
            if compare_fields(fields, tampered) is None:
                raise Failure("a changed value digest was accepted")
            tampered[-1] = (index, field_name, rows, nulls + 1, validity, lengths, values)
            if compare_fields(fields, tampered) is None:
                raise Failure("a changed null count was accepted")
            print(f"PASS {name}: digests equal, negative controls report")
        except Failure as error:
            problems += 1
            print(f"FAIL {name}: {error}")
    print(f"checks={len(FIXTURES) - problems} failures={problems}")
    return 1 if problems else 0


def _read_stream(path):
    rows = batches = total = digest = 0
    for batch in pq.ParquetFile(path).iter_batches(batch_size=BATCH_ROWS, use_threads=False):
        for array in batch.columns:
            for buffer in array.buffers():
                if buffer is not None:
                    total += buffer.size
                    digest = zlib.adler32(buffer, digest)
        rows += batch.num_rows
        batches += 1
    return rows, batches, total, digest


def stage_pyarrow_stream(args):
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    # As with zarrow-stream --repeat: earlier streams of the same file are read and dropped.
    for _ in range(args.repeat - 1):
        _read_stream(args.path)
    rows, batches, total, digest = _read_stream(args.path)
    print(f"pass rows={rows} batches={batches} bytes={total} sum={digest:x}")
    return 0


# --- dictionary output: the dictionary arrays against PyArrow's read_dictionary ---

# Below this PyArrow time per stream, the subtraction of startup leaves noise,
# so the time is not compared.
DICTIONARY_MIN_SECONDS = 0.05


def byte_array_fields(path):
    """The top-level byte-array fields of PATH, by field index: the fields the
    dictionary and view output cover. PyArrow may name a byte array large, which
    is the same Parquet type."""
    schema = pq.ParquetFile(path).schema_arrow
    byte_array = (pa.types.is_string, pa.types.is_large_string, pa.types.is_binary, pa.types.is_large_binary)
    return [index for index, field in enumerate(schema) if any(check(field.type) for check in byte_array)]


def zarrow_dictionary_fields(binary, path, indices):
    """The digests of every field of PATH from zarrow's stream, with the fields
    INDICES exported as dictionary arrays."""
    argv = [str(binary), "--digest", "--dictionary", ",".join(str(index) for index in indices), str(path)]
    proc = subprocess.run(argv, capture_output=True, text=True, timeout=TIMEOUT, env=ZARROW_ENV)
    lines = proc.stdout.splitlines()
    if proc.returncode != 0 or not lines or not lines[0].startswith("pass "):
        raise Failure(f"zarrow-stream with dictionary fields: {(lines[0] if lines else proc.stderr.strip())[:200]!r}")
    return [parse_field(line) for line in lines[1:]]


def pyarrow_dictionary_fields(path, indices):
    """The digests of every field of PATH from PyArrow's read_dictionary batches,
    each dictionary decoded to its values."""
    schema = pq.ParquetFile(path).schema_arrow
    reader = pq.ParquetFile(path, read_dictionary=[schema.names[index] for index in indices])
    columns = [Column(name) for name in reader.schema_arrow.names]
    for batch in reader.iter_batches(batch_size=BATCH_ROWS, use_threads=False):
        for column, array in zip(columns, batch.columns):
            if pa.types.is_dictionary(array.type):
                array = array.dictionary_decode()
            column.add(array)
    return [column.key(index) for index, column in enumerate(columns)]


def stage_dictionary_values(args):
    problems = checks = 0
    rows, missing = selected_rows(args)
    for name in missing:
        problems += 1
        print(f"FAIL {name}: no recorded outcome in {args.expected}")
    for name, (expected, _, _) in rows.items():
        path = Path(args.real, name)
        try:
            if expected != "pass":
                print(f"PASS {name}: {expected} as recorded; values not compared")
                checks += 1
                continue
            indices = byte_array_fields(path)
            if not indices:
                print(f"PASS {name}: no byte-array field")
                checks += 1
                continue
            problem = compare_fields(zarrow_dictionary_fields(args.zarrow, path, indices), pyarrow_dictionary_fields(path, indices))
            if problem:
                raise Failure(problem)
            print(f"PASS {name}: {len(indices)} dictionary fields, digests equal to PyArrow's read_dictionary")
            checks += 1
        except Failure as error:
            problems += 1
            print(f"FAIL {name}: {error}")
    print(f"checks={checks} failures={problems}")
    return 1 if problems else 0


def stage_dictionary_cost(args):
    problems = checks = 0
    python_startup = statistics.median(
        timed([sys.executable, "-I", "-B", __file__, "pyarrow-stream", str(args.fixture)])[0] for _ in range(3)
    )
    zarrow_startup = statistics.median(timed([str(args.zarrow), str(args.fixture)], ZARROW_ENV)[0] for _ in range(3))
    rows, missing = selected_rows(args)
    for name in missing:
        problems += 1
        print(f"FAIL {name}: no recorded outcome in {args.expected}")
    for name, (expected, peak_ratio, seconds_ratio) in rows.items():
        path = Path(args.real, name)
        try:
            if expected != "pass":
                print(f"PASS {name}: {expected} as recorded; cost not measured")
                checks += 1
                continue
            indices = byte_array_fields(path)
            if not indices:
                print(f"PASS {name}: no byte-array field")
                checks += 1
                continue
            listed = ",".join(str(index) for index in indices)
            zarrow_argv = [str(args.zarrow), "--dictionary", listed, str(path)]
            pyarrow_argv = [sys.executable, "-I", "-B", __file__, "pyarrow-dictionary-stream", "--indices", listed, str(path)]
            ours = sampled(zarrow_argv, env=ZARROW_ENV)
            theirs = sampled(pyarrow_argv)
            if ours.returncode or theirs.returncode or not ours.output.startswith("pass ") or not theirs.output.startswith("pass "):
                raise Failure(f"exit {ours.returncode} zarrow, {theirs.returncode} PyArrow")
            layout = Layout(path, args.zarrow)
            bound = layout.bound()
            if ours.peak_kib * 1024 > bound:
                raise Failure(f"peak {ours.peak_kib // 1024} MiB over the bound {bound // MIB} MiB")
            if layout.groups >= FLAT_MIN_GROUPS and ours.growth_kib() * 1024 > SLACK:
                raise Failure(f"RSS grew {ours.growth_kib() // 1024} MiB from the first to the last quarter")
            ratio_peak = ours.peak_kib / theirs.peak_kib
            if peak_ratio is not None and ratio_peak > peak_ratio:
                raise Failure(f"peak ratio {ratio_peak:.2f} over the recorded {peak_ratio:.2f}")
            ours_times, theirs_times = [], []
            for round_ in range(args.rounds):
                order = ["zarrow", "pyarrow"] if round_ % 2 == 0 else ["pyarrow", "zarrow"]
                for reader in order:
                    if reader == "zarrow":
                        wall, proc = timed(zarrow_argv, ZARROW_ENV)
                        if proc.returncode:
                            raise Failure(f"zarrow-stream failed in round {round_}")
                        ours_times.append(wall - zarrow_startup)
                    else:
                        wall, proc = timed(pyarrow_argv)
                        if proc.returncode:
                            raise Failure(f"PyArrow failed in round {round_}")
                        theirs_times.append(wall - python_startup)
            if statistics.median(theirs_times) < DICTIONARY_MIN_SECONDS:
                print(f"PASS {name}: peak ratio {ratio_peak:.2f}; too short to time (PyArrow {statistics.median(theirs_times):.3f} s after startup)")
                checks += 1
                continue
            ratio_time = statistics.median(ours_times) / statistics.median(theirs_times)
            if seconds_ratio is not None and ratio_time > seconds_ratio:
                raise Failure(f"time ratio {ratio_time:.2f} over the recorded {seconds_ratio:.2f}")
            print(
                f"PASS {name}: peak {ours.peak_kib // 1024} MiB against PyArrow read_dictionary {theirs.peak_kib // 1024} MiB, ratio {ratio_peak:.2f} "
                f"(max {_fmt(peak_ratio)}); median {statistics.median(ours_times):.3f} s against {statistics.median(theirs_times):.3f} s, "
                f"ratio {ratio_time:.2f} (max {_fmt(seconds_ratio)}), startup removed"
            )
            checks += 1
        except Failure as error:
            problems += 1
            print(f"FAIL {name}: {error}")
    print(f"checks={checks} failures={problems}")
    return 1 if problems else 0


# --- view output: the view arrays against PyArrow's plain values ---


def zarrow_view_fields(binary, path, indices):
    """The digests of every field of PATH from zarrow's stream, with the fields
    INDICES exported as binary or utf-8 view arrays."""
    argv = [str(binary), "--digest", "--views", ",".join(str(index) for index in indices), str(path)]
    proc = subprocess.run(argv, capture_output=True, text=True, timeout=TIMEOUT, env=ZARROW_ENV)
    lines = proc.stdout.splitlines()
    if proc.returncode != 0 or not lines or not lines[0].startswith("pass "):
        raise Failure(f"zarrow-stream with view fields: {(lines[0] if lines else proc.stderr.strip())[:200]!r}")
    return [parse_field(line) for line in lines[1:]]


def pyarrow_plain_fields(path):
    """The digests of every field of PATH from PyArrow's batches, read as plain values."""
    reader = pq.ParquetFile(path)
    columns = [Column(name) for name in reader.schema_arrow.names]
    for batch in reader.iter_batches(batch_size=BATCH_ROWS, use_threads=False):
        for column, array in zip(columns, batch.columns):
            column.add(array)
    return [column.key(index) for index, column in enumerate(columns)]


def stage_view_values(args):
    problems = checks = 0
    rows, missing = selected_rows(args)
    for name in missing:
        problems += 1
        print(f"FAIL {name}: no recorded outcome in {args.expected}")
    for name, (expected, _, _) in rows.items():
        path = Path(args.real, name)
        try:
            if expected != "pass":
                print(f"PASS {name}: {expected} as recorded; values not compared")
                checks += 1
                continue
            indices = byte_array_fields(path)
            if not indices:
                print(f"PASS {name}: no byte-array field")
                checks += 1
                continue
            problem = compare_fields(zarrow_view_fields(args.zarrow, path, indices), pyarrow_plain_fields(path))
            if problem:
                raise Failure(problem)
            print(f"PASS {name}: {len(indices)} view fields, digests equal to PyArrow's plain values")
            checks += 1
        except Failure as error:
            problems += 1
            print(f"FAIL {name}: {error}")
    print(f"checks={checks} failures={problems}")
    return 1 if problems else 0


def stage_pyarrow_dictionary_stream(args):
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    schema = pq.ParquetFile(args.path).schema_arrow
    indices = [int(index) for index in args.indices.split(",")] if args.indices else []
    reader = pq.ParquetFile(args.path, read_dictionary=[schema.names[index] for index in indices])
    rows = batches = total = digest = 0
    for batch in reader.iter_batches(batch_size=BATCH_ROWS, use_threads=False):
        for array in batch.columns:
            parts = [array.indices, array.dictionary] if pa.types.is_dictionary(array.type) else [array]
            for part in parts:
                for buffer in part.buffers():
                    if buffer is not None:
                        total += buffer.size
                        digest = zlib.adler32(buffer, digest)
        rows += batch.num_rows
        batches += 1
    print(f"pass rows={rows} batches={batches} bytes={total} sum={digest:x}")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="stage", required=True)
    for name in ("values", "memory", "time", "cold", "selftest", "dictionary-values", "dictionary-cost", "view-values"):
        sub = commands.add_parser(name)
        sub.add_argument("--zarrow", type=Path, required=True)
        if name == "selftest":
            sub.add_argument("--fixtures", type=Path, required=True)
            continue
        sub.add_argument("--corpus", type=Path, required=True, help="corpus.tsv: the files and their tiers")
        sub.add_argument("--tier", choices=TIERS, default="quick", help="every file of this tier and the tiers before it")
        sub.add_argument("--expected", type=Path, required=True)
        sub.add_argument("--real", type=Path, required=True)
        if name in ("time", "dictionary-cost"):
            sub.add_argument("--fixture", type=Path, required=True, help="a small file, for the startup of each reader")
            sub.add_argument("--rounds", type=int, default=3)
        if name == "time":
            sub.add_argument("--report-only", action="store_true", help="report a ratio over its bound instead of failing")
        if name == "cold":
            sub.add_argument("--rounds", type=int, default=2)
    stream = commands.add_parser("pyarrow-stream")
    stream.add_argument("--repeat", type=int, default=1, help="read the file this many times; print the last")
    stream.add_argument("path", type=Path)
    dictionary_stream = commands.add_parser("pyarrow-dictionary-stream")
    dictionary_stream.add_argument("--indices", default="", help="comma-separated field indices read as dictionaries")
    dictionary_stream.add_argument("path", type=Path)
    args = parser.parse_args()
    if args.stage == "pyarrow-stream":
        return stage_pyarrow_stream(args)
    if args.stage == "pyarrow-dictionary-stream":
        return stage_pyarrow_dictionary_stream(args)
    stages = {
        "values": stage_values,
        "memory": stage_memory,
        "time": stage_time,
        "cold": stage_cold,
        "selftest": stage_selftest,
        "dictionary-values": stage_dictionary_values,
        "dictionary-cost": stage_dictionary_cost,
        "view-values": stage_view_values,
    }
    return stages[args.stage](args)


if __name__ == "__main__":
    sys.exit(main())
