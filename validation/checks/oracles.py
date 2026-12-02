"""Compare zparq with parquet-rs, an independent decoder, file by file.

  oracles.py compare     --zparq DUMP --parquet-rs DUMP [--allow-unsupported] FILE...
  oracles.py conformance --zparq DUMP --parquet-rs DUMP --corpus DIR --expected TSV [--overrides TSV] [--bless]
  oracles.py mutate      --zparq DUMP --parquet-rs DUMP --rules TSV --output DIR
                         [--seed N] [--duration SECONDS | --cases N | --case K] FILE...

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
from collections import deque
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import random
import shutil
import subprocess
import tempfile
import sys
import threading
import time
import types
import weakref

from dumps import capture

# Both readers run with 1 GiB of address space and no core dump: a limit of one byte,
# since a limit of zero still starts the crash reporter. A reader
# that needs more fails fast (zparq with OutOfMemory, parquet-rs with an
# abort), and a failure costs no core-dump processing, which takes seconds per
# crash; the case file reproduces any failure. prlimit applies the limits and
# then execs the reader, so the reader's exit status or signal is its own.
MEMORY_LIMIT = 1 << 30
# Mutation cases run this many at a time (--workers); each case is seeded by its index,
# and results are bookkept in index order on the main thread.
WORKERS = 2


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

    def __getitem__(self, key):
        offset, length = self.index[key]
        with self.lock:
            self.output.seek(offset)
            raw = self.output.read(length)
        return json.loads(raw.decode("utf-8", "replace"))

    def __iter__(self):
        return iter(self.index)

    def __len__(self):
        return len(self.index)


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
                entry = json.loads(raw.decode("utf-8", "replace"))
                index[(entry["group"], entry["column"])] = (offset, len(raw))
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
    return FileResult(path, dump_zparq(args.zparq, path, args.timeout, args.zparq_layout), dump_parquet_rs(args.parquet_rs, path, args.timeout))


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


MUTATIONS = ("flip-bit", "set-byte", "zero-run", "truncate", "delete-run", "duplicate-run")
# The share of cases aimed at the footer. Most cases change page bytes, where
# pages are decoded; the footer cases exercise the footer parser.
FOOTER_SHARE = 0.2


def mutate_bytes(data, rng):
    """Returns the damaged bytes, the changes made, and the region the case aims
    at: "footer" or "page". A page case changes bytes from the leading magic to the
    footer; a file with no page region is changed anywhere."""
    data = bytearray(data)
    footer_length = int.from_bytes(data[-8:-4], "little") if len(data) >= 12 else 0
    footer_start = max(0, len(data) - 8 - min(footer_length, len(data)))
    footer_aim = footer_start < len(data) and rng.random() < FOOTER_SHARE
    if footer_aim:
        low, high, region = footer_start, len(data), "footer"
    elif footer_start > 4:
        low, high, region = 4, footer_start, "page"
    else:
        low, high, region = 0, len(data), "page"
    changes = []
    for _ in range(rng.randint(1, 3)):
        kind = rng.choice(MUTATIONS)
        offset = rng.randrange(low, high) if high > low else 0
        offset = min(offset, max(0, len(data) - 1))
        length = rng.randint(1, 16)
        if kind == "flip-bit" and data:
            data[offset] ^= 1 << rng.randrange(8)
        elif kind == "set-byte" and data:
            data[offset] = rng.choice((0x00, 0xFF, 0x7F, 0x80, rng.randrange(256)))
        elif kind == "zero-run":
            data[offset:offset + length] = bytes(len(data[offset:offset + length]))
        elif kind == "truncate":
            del data[offset:]
        elif kind == "delete-run":
            del data[offset:offset + length]
        elif kind == "duplicate-run":
            data[offset:offset] = data[offset:offset + length]
        changes.append(f"{kind}@{offset}")
    return bytes(data), changes, region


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
    readable = {key: column for key, column in result.zparq.columns.items() if "error" not in column}
    return all(original.columns.get(key) == column for key, column in readable.items())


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
    readable = {key: column for key, column in result.zparq.columns.items() if "error" not in column}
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
        for key, column in readable.items():
            verdict = found.get(key)
            if verdict == "agree":
                continue
            if verdict == "refused" and original is not None and original.columns.get(key) == column:
                continue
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
        request = {"path": str(path), "columns": readable, "reader": reader, "group_rows": group_rows(zparq_columns)}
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
        return {(group, column): verdict for group, column, verdict in json.loads(line)}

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
        if leaf in leaves:
            continue
        try:
            table = reference.read_row_group(group, columns=[reference.schema.column(leaf).path])
            found = compare_pyarrow.expected_leaves(table, reference.schema, first=leaf)
        except Exception:
            continue
        if len(found) == 1 and table.num_rows == rows:
            leaves[leaf] = found[0]
    return leaves, rows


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
            record = wanted[key]
            try:
                if ".".join(record.get("path", [])) != leaf["column"].path:
                    raise ValueError("path differs")
                compare_pyarrow.validate_column(record, leaf, rows)
                verdicts[key] = "agree"
            except Exception:
                verdicts[key] = "differ"
    return [(group, column, verdict) for (group, column), verdict in verdicts.items()]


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
    import duckdb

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


def mutation_case(args, inputs, index, work):
    """Writes case INDEX, checks it, and returns what the main thread records.
    The case file stays in place until the main thread has kept it or not."""
    rng = random.Random(f"{args.seed}:{index}")
    source, data = inputs[rng.randrange(len(inputs))]
    mutated, changes, region = mutate_bytes(data, rng)
    case = work / f"case-{index}.parquet"
    case.write_bytes(mutated)
    return source, changes, region, case, check_file(args, case)


def record_run(args, case):
    """The assembled record-layout dump of a mutation case: each top-level field
    the record layout refuses when it assembles its arrays, with an error for
    each of its leaves. A reader of records gets no value of such a field."""
    return dump_zparq(args.zparq, case, args.timeout, "assembled")


def cmd_mutate(args):
    rules = load_rules(args.rules)
    # Sorted by path, so a case depends on the seed and the set of files, not on
    # the order in which the shell expanded them.
    inputs = [(path, path.read_bytes()) for path in sorted(args.files, key=str)]
    args.output.mkdir(parents=True, exist_ok=False)
    work = args.output / "cases"
    work.mkdir()
    originals = {path: dump_zparq(args.zparq, path, args.timeout, args.zparq_layout) for path, _ in inputs}
    counts, regions, unexplained, kept = {}, {}, 0, {}
    pyarrow = PyArrowChild(args.timeout)
    deadline = time.monotonic() + args.duration if args.duration else None
    indices = iter([args.case] if args.case is not None else range(args.cases if args.cases else 1 << 62))
    total = 0
    pending = deque()

    def submit(pool):
        while len(pending) < 2 * args.workers:
            if deadline and time.monotonic() > deadline:
                return
            index = next(indices, None)
            if index is None:
                return
            pending.append((index, pool.submit(mutation_case, args, inputs, index, work)))

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        submit(pool)
        while pending:
            index, future = pending.popleft()
            source, changes, region, case, result = future.result()
            submit(pool)
            total += 1
            outcome = result.outcome
            counts[outcome] = counts.get(outcome, 0) + 1
            tally = regions.setdefault(region, {"cases": 0, "outcomes": {}})
            tally["cases"] += 1
            tally["outcomes"][outcome] = tally["outcomes"].get(outcome, 0) + 1
            bad = not explained(result, rules, originals[source], peer=lambda found: pyarrow.verdicts(case, found.zparq.columns),
                                record=lambda: record_run(args, case))
            if bad:
                unexplained += 1
                kind = outcome.split(":")[0]
                kept[kind] = kept.get(kind, 0) + 1
                if kept[kind] <= 3 or args.case is not None:
                    keep = args.output / f"unexplained-{index}.parquet"
                    shutil.copyfile(case, keep)
                    (args.output / f"unexplained-{index}.txt").write_text(
                        f"seed {args.seed} case {index}\nsource {source}\nchanges {' '.join(changes)}\noutcome {outcome}\n"
                        + "\n".join(result.details) + "\n")
                print(f"FAIL\tcase {index}\t{outcome}\t{source.name} {' '.join(changes)}")
                for detail in result.details[:3]:
                    print(f"\t{detail}")
            case.unlink()
    pyarrow.close()
    work.rmdir()
    summary = {
        "seed": args.seed,
        "cases": total,
        "unexplained": unexplained,
        "outcomes": counts,
        "regions": regions,
        "inputs": [{"path": str(path), "bytes": len(data)} for path, data in inputs],
    }
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
    print(f"cases={total} unexplained={unexplained} " + " ".join(f"{k}={v}" for k, v in sorted(counts.items())))
    if total == 0:
        print("no case ran")
        return 1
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
    mutate = commands.add_parser("mutate")
    common(mutate)
    mutate.add_argument("--rules", type=Path, required=True)
    mutate.add_argument("--output", type=Path, required=True)
    mutate.add_argument("--seed", type=int, default=1)
    mutate.add_argument("--duration", type=float)
    mutate.add_argument("--workers", type=int, default=WORKERS)
    mutate.add_argument("--cases", type=int)
    mutate.add_argument("--case", type=int)
    mutate.add_argument("files", nargs="+", type=Path)
    args = parser.parse_args(argv)
    if args.command == "mutate" and not (args.duration or args.cases or args.case is not None):
        parser.error("mutate needs --duration, --cases, or --case")
    return {"compare": cmd_compare, "conformance": cmd_conformance, "mutate": cmd_mutate}[args.command](args)


if __name__ == "__main__":
    sys.exit(pyarrow_child() if sys.argv[1:] == ["pyarrow-child"] else main())
