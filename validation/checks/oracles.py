"""Compare zarrow with parquet-rs, an independent decoder, file by file.

  oracles.py compare     --zarrow DUMP --parquet-rs DUMP [--allow-unsupported] FILE...
  oracles.py conformance --zarrow DUMP --parquet-rs DUMP --corpus DIR --expected TSV [--overrides TSV] [--bless]
  oracles.py mutate      --zarrow DUMP --parquet-rs DUMP --rules TSV --output DIR
                         [--seed N] [--duration SECONDS | --cases N | --case K] FILE...

Both dumps write one JSON object per row group and leaf column (validation
adapters/dump.zig and tools/peers/parquet-rs). zarrow runs in its spaced
layout unless --zarrow-layout names another dump mode, such as record for the
default reader. A column agrees when the physical type, row count, null positions or
levels, and every present value's bytes are equal.

Outcomes of a file, from worst to best: crash (zarrow died or hung, never
excused), differ (both decoded a column to different values), peer-crash
(parquet-rs died or hung, never agreement), peer-reject or peer-column-error
(parquet-rs failed where zarrow read), zarrow-reject or unsupported:NAME
(zarrow returned a named error where parquet-rs read), both-reject,
both-column-error, and pass.
"""

from __future__ import annotations

import argparse
from collections import deque
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import random
import shutil
import subprocess
import sys
import threading
import time

from dumps import capture

# Both readers run with 1 GiB of address space and no core files. A reader
# that needs more fails fast (zarrow with OutOfMemory, parquet-rs with an
# abort), and a failure costs no core-dump processing, which takes seconds per
# crash; the case file reproduces any failure. prlimit applies the limits and
# then execs the reader, so the reader's exit status or signal is its own.
MEMORY_LIMIT = 1 << 30
# Mutation cases run this many at a time; each case is seeded by its index,
# and results are bookkept in index order on the main thread.
WORKERS = 2


def limited(argv):
    return ["prlimit", f"--as={MEMORY_LIMIT}", "--core=0", "--", *argv]


class Run:
    """One dump of one file: ok, reject, crash, or timeout, with its columns."""

    def __init__(self, argv, timeout):
        self.status = "ok"
        self.columns = {}
        self.error = ""
        try:
            result = capture(limited(argv), timeout)
        except subprocess.TimeoutExpired:
            self.status = "timeout"
            return
        stderr = result.stderr.decode("utf-8", "replace").strip()
        if result.returncode < 0 or result.returncode >= 100:
            self.status = "crash"
            self.error = f"exit {result.returncode}: {stderr[-500:]}"
            return
        if result.returncode != 0:
            self.status = "reject"
            line = stderr.splitlines()[-1] if stderr else f"exit {result.returncode}"
            self.error = line.removeprefix("error: ").strip()
            return
        # A dump that exits cleanly but prints something other than its JSON lines
        # is a crash of that reader, so one damaged case cannot end a campaign.
        try:
            for line in result.stdout.decode("utf-8", "replace").splitlines():
                entry = json.loads(line)
                self.columns[(entry["group"], entry["column"])] = entry
        except (ValueError, KeyError, TypeError) as error:
            self.status = "crash"
            self.error = f"malformed dump output: {error}"
            self.columns = {}


def dump_zarrow(binary, path, timeout, layout="spaced"):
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
            return "zarrow reports no levels for a repeated column"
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
        self.zarrow = z
        self.peer = r
        self.details = []
        self.outcome = self._classify()

    def _classify(self):
        z, r = self.zarrow, self.peer
        if z.status in ("crash", "timeout"):
            self.details.append(f"zarrow {z.status}: {z.error}")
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
            self.details.append(f"zarrow: {z.error}")
            return f"zarrow-reject:{z.error.split(':')[0].split()[0]}"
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
                self.details.append(f"group {key[0]} column {key[1]}: zarrow {zc['error']}")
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
    return FileResult(path, dump_zarrow(args.zarrow, path, args.timeout, args.zarrow_layout), dump_parquet_rs(args.parquet_rs, path, args.timeout))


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


def zarrow_output(result):
    """zarrow's dump of a file on one canonical line, the form differ.tsv records."""
    columns = result.zarrow.columns
    return json.dumps([columns[key] for key in sorted(columns)], sort_keys=True, separators=(",", ":"))


def cmd_conformance(args):
    corpus = args.corpus.resolve()
    files = sorted(p for p in corpus.rglob("*.parquet"))
    expected = read_tsv(args.expected)
    # An override replaces the recorded outcome of its file for this run only;
    # a stale override fails like any other changed outcome.
    overrides = read_tsv(args.overrides) if args.overrides else {}
    # A recorded differ fixes zarrow's values too: differ.tsv holds them, so a
    # change in zarrow's output fails even though the outcome stays differ.
    differences = read_tsv(args.expected.with_name("differ.tsv"))
    failures, blessed, seen = 0, [], set()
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
        elif recorded[0] == "differ" and differences.get(name, [None])[0] != zarrow_output(result):
            failures += 1
            print(f"FAIL\tdiffer, zarrow's output is not the recorded output\t{name}")
            print(f"\trecord this line in differ.tsv if the change is intended: {zarrow_output(result)}")
        else:
            print(f"pass\t{result.outcome}\t{name}")
            continue
        for detail in result.details[:5]:
            print(f"\t{detail}")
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
    """zarrow read every column it could exactly as it reads the undamaged file;
    reading none, it refused the file as parquet-rs did."""
    readable = {key: column for key, column in result.zarrow.columns.items() if "error" not in column}
    return all(original.columns.get(key) == column for key, column in readable.items())


def explained(result, rules, original, peer=None):
    """Whether a case's outcome is a known difference, not a defect.

    `peer(result)` gives PyArrow's verdict per column zarrow read: a dict from
    (group, column) to "agree", "differ", or "refused", or None when PyArrow
    crashed or timed out. A crash of zarrow is never excused. A column of
    zarrow's that equals the undamaged file, or that PyArrow reads the same
    way, is zarrow's reading; a rule only excuses a peer part when every
    column zarrow read is one of those.
    """
    if result.outcome == "crash":
        return False
    readable = {key: column for key, column in result.zarrow.columns.items() if "error" not in column}
    matched = original is not None and matches_original(result, original)
    cache = {}

    def verdicts():
        if "value" not in cache:
            cache["value"] = peer(result) if peer is not None else None
        return cache["value"]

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

    def verdicts(self, path, zarrow_columns):
        readable = [[key[0], key[1], column] for key, column in zarrow_columns.items() if "error" not in column]
        if self.process is None or self.process.poll() is not None:
            self.start()
        line = ""
        timer = threading.Timer(self.timeout, self.process.kill)
        try:
            self.process.stdin.write(json.dumps({"path": str(path), "columns": readable}) + "\n")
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
    """Serves PyArrowChild: one JSON request per line, one JSON answer per line."""
    import compare_pyarrow

    for line in sys.stdin:
        request = json.loads(line)
        answer = [[group, column, verdict] for group, column, verdict in pyarrow_verdicts(compare_pyarrow, request)]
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


def mutation_case(args, inputs, index, work):
    """Writes case INDEX, checks it, and returns what the main thread records.
    The case file stays in place until the main thread has kept it or not."""
    rng = random.Random(f"{args.seed}:{index}")
    source, data = inputs[rng.randrange(len(inputs))]
    mutated, changes, region = mutate_bytes(data, rng)
    case = work / f"case-{index}.parquet"
    case.write_bytes(mutated)
    return source, changes, region, case, check_file(args, case)


def cmd_mutate(args):
    rules = load_rules(args.rules)
    # Sorted by path, so a case depends on the seed and the set of files, not on
    # the order in which the shell expanded them.
    inputs = [(path, path.read_bytes()) for path in sorted(args.files, key=str)]
    args.output.mkdir(parents=True, exist_ok=False)
    work = args.output / "cases"
    work.mkdir()
    originals = {path: dump_zarrow(args.zarrow, path, args.timeout, args.zarrow_layout) for path, _ in inputs}
    counts, regions, unexplained, kept = {}, {}, 0, {}
    pyarrow = PyArrowChild(args.timeout)
    deadline = time.monotonic() + args.duration if args.duration else None
    indices = iter([args.case] if args.case is not None else range(args.cases if args.cases else 1 << 62))
    total = 0
    pending = deque()

    def submit(pool):
        while len(pending) < 2 * WORKERS:
            if deadline and time.monotonic() > deadline:
                return
            index = next(indices, None)
            if index is None:
                return
            pending.append((index, pool.submit(mutation_case, args, inputs, index, work)))

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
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
            bad = not explained(result, rules, originals[source], peer=lambda found: pyarrow.verdicts(case, found.zarrow.columns))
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
        sub.add_argument("--zarrow", type=Path, required=True)
        sub.add_argument("--parquet-rs", type=Path, required=True)
        sub.add_argument("--zarrow-layout", default="spaced",
                         help="zarrow's dump mode: spaced (whole column), record, or record:N (default reader)")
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
    mutate.add_argument("--cases", type=int)
    mutate.add_argument("--case", type=int)
    mutate.add_argument("files", nargs="+", type=Path)
    args = parser.parse_args(argv)
    if args.command == "mutate" and not (args.duration or args.cases or args.case is not None):
        parser.error("mutate needs --duration, --cases, or --case")
    return {"compare": cmd_compare, "conformance": cmd_conformance, "mutate": cmd_mutate}[args.command](args)


if __name__ == "__main__":
    sys.exit(pyarrow_child() if sys.argv[1:] == ["pyarrow-child"] else main())
