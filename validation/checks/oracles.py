"""Compare zparq with parquet-rs, an independent decoder, file by file.

  oracles.py compare     --zparq DUMP --parquet-rs DUMP [--allow-unsupported] FILE...
  oracles.py conformance --zparq DUMP --parquet-rs DUMP --corpus DIR --expected TSV [--overrides TSV] [--bless]
  oracles.py judge       --zparq DUMP --parquet-rs DUMP --rules TSV [--workers N] LIST...

Both dumps write one JSON object per row group and leaf column (validation
adapters/dump.zig and tools/peers/parquet-rs). zparq runs in its spaced
layout unless --zparq-layout names another dump mode, such as record for the
default reader. A column agrees when the physical type, row count, null positions or
levels, and every present value's bytes are equal.

Outcomes of a file, from worst to best: crash (zparq died or hung, never
excused), differ (both decoded a column to different values), peer-crash
(parquet-rs died or hung, never agreement), peer-reject or peer-column-error
(parquet-rs failed where zparq read), zparq-reject or unsupported:NAME
(zparq returned a named error where parquet-rs read), both-reject,
both-column-error, and pass.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
import itertools
import json
from pathlib import Path
import re
import subprocess
import tempfile
import sys
import threading
import time
import types
import weakref

from dump_text import agree
from dumps import capture

# Both readers run with 1 GiB of address space and no core dump: a limit of one byte,
# since a limit of zero still starts the crash reporter. A reader
# that needs more fails fast (zparq with OutOfMemory, parquet-rs with an
# abort), and a failure costs no core-dump processing, which takes seconds per
# crash; the case file reproduces any failure. prlimit applies the limits and
# then execs the reader, so the reader's exit status or signal is its own.
MEMORY_LIMIT = 1 << 30
# Cases that are judged at a time (--workers).
WORKERS = 2
# A line of at most this many bytes is parsed when it is read, so malformed output shows
# at once. A longer one is checked at its two ends and parsed when its values are needed.
PARSED_AT_ONCE = 1 << 16
LONG_LINE = re.compile(rb'\{"group":(\d+),"column":(\d+),')


def limited(argv):
    return ["prlimit", f"--as={MEMORY_LIMIT}", "--core=1", "--", *argv]


class Columns(Mapping):
    """A dump's columns, keyed by (group, column), read from the dump's file on
    each access: only the line offsets are held, so a large file's values are
    never all in memory at once. The columns own the file and close it when
    they are released."""

    def __init__(self, output, index):
        self.output = output
        self.index = index
        # A campaign's worker threads share the undamaged file's dump.
        self.lock = threading.Lock()
        weakref.finalize(self, output.close)

    def raw(self, key):
        """The line of a column, as the dump wrote it."""
        offset, length = self.index[key]
        with self.lock:
            self.output.seek(offset)
            return self.output.read(length)

    def __getitem__(self, key):
        return json.loads(self.raw(key).decode("utf-8", "replace"))

    def __iter__(self):
        return iter(self.index)

    def __len__(self):
        return len(self.index)

    def readable(self):
        """The keys of the columns that were read, not refused. A quote inside a name is
        escaped and a value holds none, so the text of the field is the field."""
        return [key for key in self.index if b',"error":"' not in self.raw(key)]


def readable_keys(columns):
    """The keys of the columns of a dump that hold no error."""
    return columns.readable() if isinstance(columns, Columns) else [key for key, column in columns.items() if "error" not in column]


def same_column(first, second, key):
    """Whether two dumps by one program hold the same column under a key."""
    if key not in first or key not in second:
        return False
    if isinstance(first, Columns) and isinstance(second, Columns):
        return first.raw(key) == second.raw(key)
    return first[key] == second[key]


class Run:
    """One dump of one file: ok, reject, crash, or timeout, with its columns."""

    def __init__(self, argv, timeout):
        self.status = "ok"
        self.columns = {}
        self.error = ""
        # The dump goes to a temporary file, which the columns read a line at a time,
        # so the process holds neither the dump's text nor its parsed columns. The
        # file is on disk: /tmp is often a tmpfs, whose pages count against the
        # stage's memory cap, and cannot be dropped, for as long as the file is open.
        output = tempfile.TemporaryFile(dir="/var/tmp")
        try:
            result = subprocess.run([str(part) for part in limited(argv)], stdout=output, stderr=subprocess.PIPE, timeout=timeout)
        except subprocess.TimeoutExpired:
            output.close()
            self.status = "timeout"
            return
        if not self._read(result, output):
            output.close()

    def _read(self, result, output):
        """Indexes the dump's lines; returns whether the columns keep `output` open."""
        stderr = result.stderr.decode("utf-8", "replace").strip()
        if result.returncode < 0 or result.returncode >= 100:
            self.status = "crash"
            self.error = f"exit {result.returncode}: {stderr[-500:]}"
            return False
        if result.returncode != 0:
            self.status = "reject"
            line = stderr.splitlines()[-1] if stderr else f"exit {result.returncode}"
            self.error = line.removeprefix("error: ").strip()
            return False
        # A dump that exits cleanly but prints something other than its JSON lines
        # is a crash of that reader, so one damaged case cannot end a campaign.
        index = {}
        try:
            output.seek(0)
            offset = 0
            for raw in output:
                if len(raw) <= PARSED_AT_ONCE:
                    entry = json.loads(raw.decode("utf-8", "replace"))
                    key = entry["group"], entry["column"]
                else:
                    start = LONG_LINE.match(raw)
                    if start is None or not raw.endswith((b"]}\n", b'"}\n', b"null}\n")):
                        raise ValueError(f"a line of {len(raw)} bytes that is no column")
                    key = int(start[1]), int(start[2])
                index[key] = (offset, len(raw))
                offset += len(raw)
        except (ValueError, KeyError, TypeError) as error:
            self.status = "crash"
            self.error = f"malformed dump output: {error}"
            return False
        self.columns = Columns(output, index)
        return True


def dump_zparq(binary, path, timeout, layout="spaced"):
    return Run([str(binary), str(path), "file", layout], timeout)


def dump_parquet_rs(binary, path, timeout):
    return Run([str(binary), str(path)], timeout)


def compare_column(z, r):
    """Returns None when the column agrees, else the first difference."""
    if z["path"] != r["path"]:
        return f"path {z['path']} != {r['path']}"
    if z["physical"] != r["physical"]:
        return f"physical type {z['physical']} != {r['physical']}"
    if z["rows"] != r["rows"]:
        return f"rows {z['rows']} != {r['rows']}"
    present = [value for value in z["values"] if value is not None]
    max_def = r["max_definition_level"]
    if z.get("definition_levels") is not None:
        if z["definition_levels"] != r["definition_levels"]:
            return "definition levels differ"
        if (z.get("repetition_levels") or []) != r["repetition_levels"]:
            return "repetition levels differ"
    else:
        if r["max_repetition_level"] != 0:
            return "zparq reports no levels for a repeated column"
        expected = [level == max_def for level in r["definition_levels"]] if max_def else [True] * r["rows"]
        if [value is not None for value in z["values"]] != expected:
            return "null positions differ"
    if present != r["values"]:
        for index, (a, b) in enumerate(zip(present, r["values"])):
            if a != b:
                return f"value {index}: {a} != {b}"
        return f"present value count {len(present)} != {len(r['values'])}"
    return None


class FileResult:
    def __init__(self, path, z, r):
        self.path = path
        self.zparq = z
        self.peer = r
        self.details = []
        self.outcome = self._classify()

    def _classify(self):
        z, r = self.zparq, self.peer
        if z.status in ("crash", "timeout"):
            self.details.append(f"zparq {z.status}: {z.error}")
            return "crash"
        if r.status in ("crash", "timeout"):
            self.details.append(f"parquet-rs {r.status}: {r.error}")
            if z.status == "reject":
                return "peer-crash"
            refused = sorted({c["error"] for c in z.columns.values() if "error" in c})
            return ",".join(["peer-crash", *(f"unsupported:{name}" for name in refused)])
        if z.status == "reject":
            if r.status == "reject":
                return "both-reject"
            self.details.append(f"zparq: {z.error}")
            return f"zparq-reject:{z.error.split(':')[0].split()[0]}"
        if r.status == "reject":
            self.details.append(f"parquet-rs: {r.error}")
            refused = sorted({c["error"] for c in z.columns.values() if "error" in c})
            return ",".join(["peer-reject", *(f"unsupported:{name}" for name in refused)])
        outcomes = set()
        for key in sorted(set(z.columns) | set(r.columns)):
            # The text decides most columns; only the others are parsed.
            if isinstance(z.columns, Columns) and isinstance(r.columns, Columns) and key in z.columns and key in r.columns \
                    and agree(z.columns.raw(key), r.columns.raw(key)):
                continue
            zc, rc = z.columns.get(key), r.columns.get(key)
            if zc is None or rc is None:
                self.details.append(f"group {key[0]} column {key[1]}: reported by only one reader")
                return "differ"
            if "error" in zc and "error" in rc:
                outcomes.add("both-column-error")
            elif "error" in zc:
                outcomes.add(f"unsupported:{zc['error']}")
                self.details.append(f"group {key[0]} column {key[1]}: zparq {zc['error']}")
            elif "error" in rc:
                outcomes.add("peer-column-error")
                self.details.append(f"group {key[0]} column {key[1]}: parquet-rs {rc['error']}")
            else:
                difference = compare_column(zc, rc)
                if difference:
                    self.details.append(f"group {key[0]} column {key[1]} {zc['path']}: {difference}")
                    return "differ"
        if not outcomes:
            return "pass"
        return ",".join(sorted(outcomes))


def check_file(args, path):
    return check_layouts(args, path, [args.zparq_layout])[0]


def check_layouts(args, path, layouts):
    """The result of a file in each layout of zparq, against one run of parquet-rs."""
    peer = dump_parquet_rs(args.parquet_rs, path, args.timeout)
    return [FileResult(path, dump_zparq(args.zparq, path, args.timeout, layout), peer) for layout in layouts]


def cmd_compare(args):
    failures = 0
    for path in args.files:
        result = check_file(args, path)
        bad = result.outcome in ("crash", "differ") or result.outcome.startswith("peer") \
            or (not args.allow_unsupported and result.outcome != "pass")
        failures += bad
        print(f"{'FAIL' if bad else 'pass'}\t{result.outcome}\t{path}")
        for detail in result.details[:5]:
            print(f"\t{detail}")
    print(f"files={len(args.files)} failures={failures}")
    return 1 if failures else 0


def read_tsv(path):
    rows = {}
    if path.exists():
        for line in path.read_text().splitlines():
            if line and not line.startswith("#"):
                fields = line.split("\t")
                rows[fields[0]] = fields[1:]
    return rows


def zparq_output(result):
    """zparq's dump of a file on one canonical line, the form differ.tsv records."""
    columns = result.zparq.columns
    return json.dumps([columns[key] for key in sorted(columns)], sort_keys=True, separators=(",", ":"))


def cmd_conformance(args):
    corpus = args.corpus.resolve()
    files = sorted(p for p in corpus.rglob("*.parquet"))
    expected = read_tsv(args.expected)
    # An override replaces the recorded outcome of its file for this run only;
    # a stale override fails like any other changed outcome.
    overrides = read_tsv(args.overrides) if args.overrides else {}
    # A recorded differ fixes zparq's values too: differ.tsv holds them, so a
    # change in zparq's output fails even though the outcome stays differ.
    differences = read_tsv(args.expected.with_name("differ.tsv"))
    failures, blessed, seen = 0, [], set()
    child = PyArrowChild(args.timeout)
    for path in files:
        name = str(path.relative_to(corpus))
        seen.add(name)
        result = check_file(args, path)
        recorded = overrides.get(name, expected.get(name))
        if recorded is None:
            if args.bless and result.outcome not in ("crash", "differ"):
                blessed.append(f"{name}\t{result.outcome}\t")
                print(f"bless\t{result.outcome}\t{name}")
                continue
            failures += 1
            print(f"FAIL\tno recorded outcome ({result.outcome})\t{name}")
        elif result.outcome == "crash":
            failures += 1
            print(f"FAIL\tcrash (recorded {recorded[0]})\t{name}")
        elif recorded[0] != result.outcome:
            failures += 1
            print(f"FAIL\t{result.outcome} (recorded {recorded[0]})\t{name}")
        elif recorded[0] == "differ" and differences.get(name, [None])[0] != zparq_output(result):
            failures += 1
            print(f"FAIL\tdiffer, zparq's output is not the recorded output\t{name}")
            print(f"\trecord this line in differ.tsv if the change is intended: {zparq_output(result)}")
        elif args.zparq_layout == "spaced" and "peer-reject" in result.outcome.split(","):
            # parquet-rs refuses the file, so its values are checked by the other readers:
            # PyArrow, and DuckDB where PyArrow refuses the column. The record layout is
            # not checked this way; it is compared with the spaced layout by the other stages.
            checked = independent_verdicts(child, result, path)
            if checked is None:
                failures += 1
                print(f"FAIL\tan independent reader crashed or timed out\t{name}")
            elif any(verdict == "differ" for _, verdict in checked.values()):
                failures += 1
                print(f"FAIL\tzparq's values differ from an independent reader\t{name}")
                for (group, column), (reader, verdict) in sorted(checked.items()):
                    if verdict == "differ":
                        print(f"\t{reader} differs from zparq in group {group} column {column}")
            else:
                print(f"pass\t{result.outcome}\t{name}")
                print(f"\tindependent readers: {describe_checks(checked)}")
                continue
        else:
            print(f"pass\t{result.outcome}\t{name}")
            continue
        for detail in result.details[:5]:
            print(f"\t{detail}")
    child.close()
    for name in sorted((set(expected) | set(overrides)) - seen):
        failures += 1
        print(f"FAIL\trecorded file is missing from the corpus\t{name}")
    if blessed:
        with args.expected.open("a") as out:
            out.write("\n".join(blessed) + "\n")
    counts = {}
    for name in seen:
        outcome = (expected.get(name) or ["?"])[0]
        counts[outcome.split(":")[0]] = counts.get(outcome.split(":")[0], 0) + 1
    print("files=%d failures=%d %s" % (len(files), failures, " ".join(f"{k}={v}" for k, v in sorted(counts.items()))))
    return 1 if failures else 0


AGREEMENT = {"pass", "both-reject", "both-column-error"}


def load_rules(path):
    """Rows of outcome pattern, detail text ("-" for any), and reason."""
    rules = []
    for line in path.read_text().splitlines():
        if line and not line.startswith("#"):
            pattern, detail, reason = line.split("\t")[:3]
            rules.append((pattern, detail, reason))
    return rules


def rule_matches(part, details, rule):
    pattern, detail, _ = rule
    if not (part == pattern or (pattern.endswith("*") and part.startswith(pattern[:-1]))):
        return False
    return detail == "-" or any(detail in line for line in details)


def matches_original(result, original):
    """Whether every column zparq read equals the undamaged file's column. With no
    column read this holds vacuously: zparq's refusal is not compared with any peer's."""
    return all(same_column(original.columns, result.zparq.columns, key) for key in readable_keys(result.zparq.columns))


def record_refusals(record):
    """The top-level fields that a record-layout dump refuses: each field with a
    column the dump reports as an error. A dump refused as a whole names none."""
    if record is None or record.status != "ok":
        return set()
    return {column["path"][0] for column in record.columns.values() if "error" in column}


def explained(result, rules, original, peer=None, record=None):
    """Whether a case's outcome is a known difference, not a defect.

    `peer(result)` gives PyArrow's verdict per column zparq read: a dict from
    (group, column) to "agree", "differ", or "refused", or None when PyArrow
    crashed or timed out. A crash of zparq is never excused. A column of
    zparq's that equals the undamaged file, or that PyArrow reads the same
    way, is zparq's reading; a rule only excuses a peer part when every
    column zparq read is one of those.

    `record()` gives the assembled record-layout dump of the case, a Run, and is
    called only when needed. A column that PyArrow reads differently or refuses is
    still zparq's reading when parquet-rs reads it exactly as zparq does and the
    record layout refuses its top-level field when it assembles the arrays: no
    record a reader gets holds a value of that field. When parquet-rs crashed and
    PyArrow refuses the column, no peer reads it, and the record layout's refusal
    of its field is the check.
    """
    if result.outcome == "crash":
        return False
    if all(part in AGREEMENT for part in result.outcome.split(",")):
        return True
    readable = readable_keys(result.zparq.columns)
    matched = original is not None and matches_original(result, original)
    peer_crashed = "peer-crash" in result.outcome.split(",")
    cache = {}

    def verdicts():
        if "value" not in cache:
            cache["value"] = peer(result) if peer is not None else None
        return cache["value"]

    def refused_fields():
        if "fields" not in cache:
            cache["fields"] = record_refusals(record() if record is not None else None)
        return cache["fields"]

    def read_alike(key, column):
        theirs = result.peer.columns.get(key)
        return theirs is not None and "error" not in theirs and compare_column(column, theirs) is None

    def agree_all():
        found = verdicts()
        return bool(readable) and found is not None and all(found.get(key) == "agree" for key in readable)

    def checked():
        if matched:
            return True
        found = verdicts()
        if found is None:
            return False
        for key in readable:
            verdict = found.get(key)
            if verdict == "agree":
                continue
            if verdict == "refused" and original is not None and same_column(original.columns, result.zparq.columns, key):
                continue
            column = result.zparq.columns[key]
            if verdict in ("differ", "refused") and read_alike(key, column) and column["path"][0] in refused_fields():
                continue
            # parquet-rs crashed and PyArrow refuses, so no peer reads the column;
            # the default reader refuses its field, so no record holds its values.
            if verdict == "refused" and peer_crashed and column["path"][0] in refused_fields():
                continue
            return False
        return True

    for part in result.outcome.split(","):
        if part in AGREEMENT:
            continue
        if part == "differ":
            if agree_all():
                continue
            return False
        if part.startswith("peer") and matched:
            continue
        # A crash of parquet-rs says nothing of zparq when PyArrow reads every column alike.
        if part == "peer-crash" and agree_all():
            continue
        if any(rule_matches(part, result.details, rule) for rule in rules) and checked():
            continue
        if part.startswith("peer") and agree_all():
            continue
        return False
    return True


def group_rows(zparq_columns):
    """Each row group's row count from zparq's dump, by group index; None for a
    group whose count no column reports."""
    counts = {}
    for (group, _), column in zparq_columns.items():
        if "rows" in column:
            counts.setdefault(group, column["rows"])
    return [counts.get(group) for group in range(max(counts, default=-1) + 1)]


class PyArrowChild:
    """PyArrow's verdicts on damaged cases, from one child process that stays
    up for the run. A crash or a hang of PyArrow ends the child, never the
    campaign, and the case that asked is not excused."""

    def __init__(self, timeout):
        self.timeout = timeout
        self.process = None

    def start(self):
        self.process = subprocess.Popen(
            [sys.executable, "-B", str(Path(__file__).resolve()), "pyarrow-child"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
        )

    def verdicts(self, path, zparq_columns, reader="pyarrow"):
        readable = [[key[0], key[1], column] for key, column in zparq_columns.items() if "error" not in column]
        answer = self.ask({"path": str(path), "columns": readable, "reader": reader, "group_rows": group_rows(zparq_columns)})
        return None if answer is None else {(group, column): verdict for group, column, verdict in answer}

    def ask(self, request):
        """The child's answer, or None when it crashed or timed out."""
        if self.process is None or self.process.poll() is not None:
            self.start()
        line = ""
        timer = threading.Timer(self.timeout, self.process.kill)
        try:
            self.process.stdin.write(json.dumps(request) + "\n")
            self.process.stdin.flush()
            timer.start()
            line = self.process.stdout.readline()
        except (BrokenPipeError, OSError, ValueError):
            pass
        finally:
            timer.cancel()
        if not line.endswith("\n"):
            self.close()
            return None
        return json.loads(line)

    def close(self):
        if self.process is not None:
            self.process.kill()
            self.process.wait()
            self.process = None


def pyarrow_child():
    """Serves PyArrowChild: one JSON request per line, one JSON answer per line.
    A request whose reader is duckdb gets DuckDB's verdicts, the others PyArrow's."""
    import compare_pyarrow

    for line in sys.stdin:
        request = json.loads(line)
        if "ipc" in request:
            print(json.dumps(ipc_verdict(*request["ipc"])), flush=True)
            continue
        if request.get("reader") == "duckdb":
            verdicts = duckdb_verdicts(compare_pyarrow, request)
        else:
            verdicts = pyarrow_verdicts(compare_pyarrow, request)
        answer = [[group, column, verdict] for group, column, verdict in verdicts]
        print(json.dumps(answer), flush=True)
    return 0


def field_leaves(reference):
    """Each top-level field's name and its first and end leaf index, or None
    when two top-level fields share a name and PyArrow cannot select one."""
    schema = reference.schema
    roots = [schema.column(index).path.split(".")[0] for index in range(len(schema))]
    names = reference.schema_arrow.names
    if len(set(names)) != len(names):
        return None
    spans, start = [], 0
    for name in names:
        end = start
        while end < len(roots) and roots[end] == name:
            end += 1
        if end == start:
            return None
        spans.append((name, start, end))
        start = end
    return spans if start == len(roots) else None


def group_leaves(compare_pyarrow, reference, group, wanted_leaves):
    """PyArrow's expected leaves of row group GROUP by leaf index, with the
    group's row count. A group PyArrow cannot read whole is read one top-level
    field at a time, then one leaf at a time, so a damaged column refuses only
    the leaves that cannot be read."""
    try:
        table = reference.read_row_group(group)
        return dict(enumerate(compare_pyarrow.expected_leaves(table, reference.schema))), table.num_rows
    except Exception:
        pass
    leaves, rows = {}, reference.metadata.row_group(group).num_rows
    spans = field_leaves(reference)
    for name, start, end in spans or []:
        if not any(start <= leaf < end for leaf in wanted_leaves):
            continue
        try:
            table = reference.read_row_group(group, columns=[name])
            found = compare_pyarrow.expected_leaves(table, reference.schema, first=start)
        except Exception:
            continue
        if len(found) != end - start or table.num_rows != rows:
            continue
        leaves.update({start + index: leaf for index, leaf in enumerate(found)})
    # A struct or list that holds a damaged leaf is refused whole, though its other
    # leaves may read alone. Each leaf still missing is read by its own path.
    for leaf in wanted_leaves:
        if leaf not in leaves and (alone := leaf_alone(compare_pyarrow, reference, group, leaf)) is not None:
            leaves[leaf] = alone
    return leaves, rows


def leaf_alone(compare_pyarrow, reference, group, leaf):
    """PyArrow's expected leaf when it reads no other column, or None if it cannot."""
    try:
        table = reference.read_row_group(group, columns=[reference.schema.column(leaf).path])
        found = compare_pyarrow.expected_leaves(table, reference.schema, first=leaf)
    except Exception:
        return None
    return found[0] if len(found) == 1 and table.num_rows == reference.metadata.row_group(group).num_rows else None


# The bytes of an INT32 that a column of a narrower integer uses.
NARROW = {"INT_8": 1, "UINT_8": 1, "INT_16": 2, "UINT_16": 2}


def narrowed(record, column):
    """The record with each value of a narrow integer column cut to its width and
    extended again, as PyArrow reads a stored INT32 that is out of the type's range."""
    size = NARROW.get(column.converted_type)
    if size is None:
        return record

    def cut(value):
        number = int.from_bytes(bytes.fromhex(value)[:size], "little", signed=column.converted_type.startswith("INT"))
        return number.to_bytes(4, "little", signed=number < 0).hex()

    return {**record, "values": [None if value is None else cut(value) for value in record["values"]]}


def pyarrow_verdicts(compare_pyarrow, request):
    """Compares each requested column with PyArrow's read of the file, by the
    value, null, level, and path checks of compare_pyarrow. A column PyArrow
    cannot read is refused; see group_leaves for how far a refusal reaches."""
    wanted = {(group, column): record for group, column, record in request["columns"]}
    try:
        reference = compare_pyarrow.pq.ParquetFile(request["path"])
    except Exception:
        return [(group, column, "refused") for group, column in wanted]
    verdicts = {}
    for group in range(reference.num_row_groups):
        keys = [key for key in wanted if key[0] == group]
        if not keys:
            continue
        leaves, rows = group_leaves(compare_pyarrow, reference, group, [key[1] for key in keys])
        for key in keys:
            if key[1] not in leaves:
                verdicts[key] = "refused"
                continue
            leaf = leaves[key[1]]
            record = narrowed(wanted[key], leaf["column"])

            def agrees(leaf):
                try:
                    if ".".join(record.get("path", [])) != leaf["column"].path:
                        raise ValueError("path differs")
                    compare_pyarrow.validate_column(record, leaf, rows)
                    return True
                except Exception:
                    return False

            # PyArrow takes a struct's nulls from one of its leaves. When damage makes the
            # leaves disagree, the others are right only when they are read alone.
            verdicts[key] = "agree" if agrees(leaf) or ((alone := leaf_alone(compare_pyarrow, reference, group, key[1])) is not None and agrees(alone)) else "differ"
    return [(group, column, verdict) for (group, column), verdict in verdicts.items()]


# What PyArrow's full validation says of a value that its type does not allow. Both readers
# pass values on as they are stored, so only the other messages, which are about lengths,
# offsets, indices, and views, are of arrays that must not be handed out.
VALUE_RULES = ("Invalid UTF8", "does not fit in precision", "whole number of days", "within the acceptable range", "padding bytes were not all zero",
               "has inlined prefix")


NAME_REFUSED = "Python takes no field name that is not UTF-8"


def ipc_verdict(damaged, written):
    """What PyArrow says of a damaged IPC file and of the stream that zparq wrote from what
    it read there: invalid when the stream holds arrays that are not valid Arrow (VALUE_RULES aside), refused
    when PyArrow does not take the damaged file itself, else agree or differ.

    Names are not compared, since a name in Arrow's C interface ends at a NUL. A file holds
    its schema twice, and PyArrow takes the copy that zparq does not, so a type that differs
    there is no fault either."""
    import pyarrow as pa
    import pyarrow.compute as pc
    from equality import equal_array

    def lengths(array):
        """Those of the lists or maps of an array."""
        return pc.subtract(array.offsets[1:], array.offsets[:-1])

    def difference(first, second):
        """What differs between two arrays, or None. Struct fields are taken by position."""
        nested = [(pa.types.is_struct(array.type), pa.types.is_map(array.type), pa.types.is_list(array.type)) for array in (first, second)]
        if nested[0] != nested[1] or not any(nested[0]) and first.type != second.type:
            return f"type {first.type}, zparq {second.type}"
        if not first.is_valid().equals(second.is_valid()):
            return f"nulls of {first.type}"
        if not any(nested[0]):
            return None if equal_array(first, second) else f"values of {first.type}"
        first, second = first.filter(first.is_valid()), second.filter(second.is_valid())
        if pa.types.is_struct(first.type):
            if first.type.num_fields != second.type.num_fields:
                return f"type {first.type}, zparq {second.type}"
            pairs = [(first.field(place), second.field(place)) for place in range(first.type.num_fields)]
        elif not lengths(first).equals(lengths(second)):
            return f"lengths of {first.type}"
        else:
            pairs = [(first.keys, second.keys), (first.items, second.items)] if pa.types.is_map(first.type) else [(first.flatten(), second.flatten())]
        return next((found for found in (difference(*pair) for pair in pairs) if found), None)

    def is_file(path):
        with open(path, "rb") as source:
            return source.read(6) == b"ARROW1"

    def batches(path):
        """The batches up to the first that cannot be read, and the error."""
        found = []
        try:
            reader = pa.ipc.open_file(pa.memory_map(path)) if is_file(path) else pa.ipc.open_stream(path)
            count = reader.num_record_batches if hasattr(reader, "num_record_batches") else None
            for index in itertools.count():
                if index == count:
                    break
                batch = reader.read_next_batch() if count is None else reader.get_batch(index)
                for column in batch.columns:
                    try:
                        column.validate(full=True)
                    except pa.ArrowInvalid as error:
                        if not any(rule in str(error) for rule in VALUE_RULES):
                            raise
                found.append(batch)
        except StopIteration:
            pass
        except UnicodeDecodeError:
            return found, NAME_REFUSED
        except (pa.ArrowException, OSError, ValueError) as error:
            return found, str(error)
        return found, None

    ours, wrong = batches(written)
    if wrong == NAME_REFUSED:
        return ["refused", wrong]
    if wrong is not None:
        return ["invalid", wrong]
    theirs, refusal = batches(damaged)
    for number, (left, right) in enumerate(zip(theirs, ours)):
        if left.num_rows != right.num_rows or left.num_columns != right.num_columns:
            return ["differ", f"batch {number}: {left.num_rows} rows of {left.num_columns} columns, zparq {right.num_rows} of {right.num_columns}"]
        for index, (expected, actual) in enumerate(zip(left.columns, right.columns)):
            found = difference(expected, actual)
            if found and not (found.startswith("type ") and is_file(damaged)):
                return ["differ", f"batch {number} column {index}: {found}"]
    if len(ours) > len(theirs):
        return ["refused", refusal or f"PyArrow reads {len(theirs)} batches, zparq {len(ours)}"]
    return ["agree", ""]


def duckdb_column(compare_pyarrow, piece, record):
    """DuckDB's verdict on one flat column of a row group: agree or differ, or
    refused when the column is nested or DuckDB's column has no value form
    that physical_values gives."""
    path = record.get("path", [])
    if len(path) != 1 or path[0] not in piece.column_names:
        return "refused"
    # A fixed-width column's width is the byte length of any of its values.
    width = next((len(value) // 2 for value in record["values"] if value is not None), 0)
    column = types.SimpleNamespace(physical_type=compare_pyarrow.PHYSICAL_TYPES[record["physical"]], length=width)
    try:
        values = list(compare_pyarrow.physical_values(piece.column(path[0]).combine_chunks(), column, spaced=True))
        expected = compare_pyarrow.wire_values(column, record["values"])
    except Exception:
        return "refused"
    return "agree" if len(values) == record["rows"] and values == expected else "differ"


def duckdb_verdicts(compare_pyarrow, request):
    """DuckDB's verdicts on the requested columns, as pyarrow_verdicts gives PyArrow's.
    DuckDB's rows are cut at zparq's row-group counts (request group_rows); a table
    whose row count is not their sum differs on every column. A file DuckDB refuses
    is refused on every column."""
    from single_thread import duckdb

    wanted = {(group, column): record for group, column, record in request["columns"]}
    rows = request["group_rows"]
    if not wanted or any(count is None for count in rows):
        return [(group, column, "refused") for group, column in wanted]
    try:
        table = duckdb.sql("SELECT * FROM read_parquet(?)", params=[request["path"]]).arrow()
        table = table.read_all() if hasattr(table, "read_all") else table
    except Exception:
        return [(group, column, "refused") for group, column in wanted]
    if table.num_rows != sum(rows):
        return [(group, column, "differ") for group, column in wanted]
    starts = [sum(rows[:group]) for group in range(len(rows))]
    return [
        (group, column, duckdb_column(compare_pyarrow, table.slice(starts[group], rows[group]), record))
        for (group, column), record in wanted.items()
    ]


def independent_verdicts(child, result, path):
    """Each column zparq reads, checked by PyArrow, or by DuckDB where PyArrow
    refuses it: {(group, column): (reader, verdict)}. None when a reader crashed
    or timed out."""
    found = child.verdicts(path, result.zparq.columns)
    if found is None:
        return None
    checked = {key: ("pyarrow", verdict) for key, verdict in found.items()}
    refused = [key for key, verdict in found.items() if verdict == "refused"]
    if refused:
        second = child.verdicts(path, result.zparq.columns, reader="duckdb")
        if second is None:
            return None
        for key in refused:
            checked[key] = ("duckdb", second.get(key, "refused"))
    return checked


def describe_checks(checked):
    """The readers' verdicts as one line: each reader's agreements, and the columns none read."""
    counts = {}
    for reader, verdict in checked.values():
        label = "no reader" if verdict == "refused" else f"{reader} {verdict}"
        counts[label] = counts.get(label, 0) + 1
    return ", ".join(f"{label} {counts[label]}" for label in sorted(counts)) or "no column read"


def record_run(args, case):
    """The assembled record-layout dump of a mutation case: each top-level field
    the record layout refuses when it assembles its arrays, with an error for
    each of its leaves. A reader of records gets no value of such a field."""
    return dump_zparq(args.zparq, case, args.timeout, "assembled")


def cmd_judge(args):
    """Judges the cases that `validate fuzz --keep` kept: damaged files of which zparq read
    a column otherwise than in the undamaged file. See `explained` for what passes."""
    rules = load_rules(args.rules)
    cases, ipc_cases = [], []
    for listing in args.lists:
        for line in listing.read_text().splitlines():
            index, source, reads, changes = line.split("\t")
            if not source.endswith(".parquet"):
                ipc_cases.append((listing.with_name(f"case-{index}.arrow"), Path(source), changes))
                continue
            layouts = {"columns": ["spaced"], "records": ["record"], "both": ["spaced", "record"]}[reads]
            cases.append((listing.with_name(f"case-{index}.parquet"), Path(source), layouts, changes))
    sources = sorted({(source, layout) for _, source, layouts, _ in cases for layout in layouts}, key=str)
    counts, unexplained = {}, 0
    pyarrow = PyArrowChild(args.timeout)
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        originals = dict(zip(sources, pool.map(lambda key: dump_zparq(args.zparq, key[0], args.timeout, key[1]), sources)))
        # The dumps hold every value, so only a few cases wait at a time.
        for start in range(0, len(cases), 4 * args.workers):
            batch = cases[start:start + 4 * args.workers]
            judged = pool.map(lambda item: check_layouts(args, item[0], item[2]), batch)
            for case, source, layout, changes, result in ((case, source, layout, changes, result) for (case, source, layouts, changes), results in zip(batch, judged)
                                                          for layout, result in zip(layouts, results)):
                counts[result.outcome] = counts.get(result.outcome, 0) + 1
                if explained(result, rules, originals[source, layout], peer=lambda found: pyarrow.verdicts(case, found.zparq.columns),
                             record=lambda: record_run(args, case)):
                    continue
                unexplained += 1
                print(f"FAIL\t{case}\t{layout}\t{result.outcome}\t{source.name} {changes}")
                for detail in result.details[:3]:
                    print(f"\t{detail}")
    for case, source, changes in ipc_cases:
        verdict, reason = pyarrow.ask({"ipc": [str(case), str(case.with_suffix(".out"))]}) or ("peer-crash", "PyArrow crashed or timed out")
        counts[f"ipc-{verdict}"] = counts.get(f"ipc-{verdict}", 0) + 1
        if verdict in ("invalid", "differ"):
            unexplained += 1
            print(f"FAIL\t{case}\tipc\t{verdict}\t{source.name} {changes}\n\t{reason}")
    pyarrow.close()
    print(f"cases={len(cases) + len(ipc_cases)} readings={sum(counts.values())} unexplained={unexplained} " + " ".join(f"{k}={v}" for k, v in sorted(counts.items(), key=lambda item: -item[1])[:8]))
    return 1 if unexplained else 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)

    def common(sub):
        sub.add_argument("--zparq", type=Path, required=True)
        sub.add_argument("--parquet-rs", type=Path, required=True)
        sub.add_argument("--zparq-layout", default="spaced",
                         help="zparq's dump mode: spaced (whole column), record, or record:N (default reader)")
        sub.add_argument("--timeout", type=float, default=60)

    compare = commands.add_parser("compare")
    common(compare)
    compare.add_argument("--allow-unsupported", action="store_true")
    compare.add_argument("files", nargs="+", type=Path)
    conformance = commands.add_parser("conformance")
    common(conformance)
    conformance.add_argument("--corpus", type=Path, required=True)
    conformance.add_argument("--expected", type=Path, required=True)
    conformance.add_argument("--overrides", type=Path, help="outcomes that replace the recorded ones for their files")
    conformance.add_argument("--bless", action="store_true")
    judge = commands.add_parser("judge")
    common(judge)
    judge.add_argument("--rules", type=Path, required=True)
    judge.add_argument("--workers", type=int, default=WORKERS)
    judge.add_argument("lists", type=Path, nargs="+", help="the cases-K.tsv files that `validate fuzz --keep` wrote, beside their cases")
    args = parser.parse_args(argv)
    return {"compare": cmd_compare, "conformance": cmd_conformance, "judge": cmd_judge}[args.command](args)


if __name__ == "__main__":
    sys.exit(pyarrow_child() if sys.argv[1:] == ["pyarrow-child"] else main())
