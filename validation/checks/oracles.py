"""Compare zarrow with parquet-rs, an independent decoder, file by file.

  oracles.py compare     --zarrow DUMP --parquet-rs DUMP [--allow-unsupported] FILE...
  oracles.py conformance --zarrow DUMP --parquet-rs DUMP --corpus DIR --expected TSV [--bless]
  oracles.py mutate      --zarrow DUMP --parquet-rs DUMP --rules TSV --output DIR
                         [--seed N] [--duration SECONDS | --cases N | --case K] FILE...

Both dumps write one JSON object per row group and leaf column (validation
adapters/dump.zig and tools/peers/parquet-rs). zarrow runs in its spaced
layout. A column agrees when the physical type, row count, null positions or
levels, and every present value's bytes are equal.

Outcomes of a file, from worst to best: crash (zarrow died or hung, never
excused), differ (both decoded a column to different values), peer-reject or
peer-column-error (parquet-rs failed where zarrow read), zarrow-reject or
unsupported:NAME (zarrow returned a named error where parquet-rs read),
both-reject, and pass.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import random
import resource
import shutil
import subprocess
import sys
import time

# Both readers run with 1 GiB of address space and no core files. A reader
# that needs more fails fast (zarrow with OutOfMemory, parquet-rs with an
# abort), and a failure costs no core-dump processing, which takes seconds per
# crash; the case file reproduces any failure.
MEMORY_LIMIT = 1 << 30


def _limit_memory():
    resource.setrlimit(resource.RLIMIT_AS, (MEMORY_LIMIT, MEMORY_LIMIT))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


class Run:
    """One dump of one file: ok, reject, crash, or timeout, with its columns."""

    def __init__(self, argv, timeout):
        self.status = "ok"
        self.columns = {}
        self.error = ""
        try:
            result = subprocess.run(argv, capture_output=True, timeout=timeout, preexec_fn=_limit_memory)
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
        for line in result.stdout.decode("utf-8", "replace").splitlines():
            entry = json.loads(line)
            self.columns[(entry["group"], entry["column"])] = entry


def dump_zarrow(binary, path, timeout):
    return Run([str(binary), str(path), "file", "spaced"], timeout)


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
            r = None
        if z.status == "reject":
            if r is None or r.status == "reject":
                return "both-reject"
            self.details.append(f"zarrow: {z.error}")
            return f"zarrow-reject:{z.error.split(':')[0].split()[0]}"
        if r is None or r.status == "reject":
            self.details.append(f"parquet-rs: {r.error if r else 'crashed'}")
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
    return FileResult(path, dump_zarrow(args.zarrow, path, args.timeout), dump_parquet_rs(args.parquet_rs, path, args.timeout))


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


def cmd_conformance(args):
    corpus = args.corpus.resolve()
    files = sorted(p for p in corpus.rglob("*.parquet"))
    expected = read_tsv(args.expected)
    failures, blessed, seen = 0, [], set()
    for path in files:
        name = str(path.relative_to(corpus))
        seen.add(name)
        result = check_file(args, path)
        recorded = expected.get(name)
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
        else:
            print(f"pass\t{result.outcome}\t{name}")
            continue
        for detail in result.details[:5]:
            print(f"\t{detail}")
    for name in sorted(set(expected) - seen):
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


def mutate_bytes(data, rng):
    data = bytearray(data)
    footer_length = int.from_bytes(data[-8:-4], "little") if len(data) >= 12 else 0
    footer_start = max(0, len(data) - 8 - min(footer_length, len(data)))
    changes = []
    for _ in range(rng.randint(1, 3)):
        kind = rng.choice(MUTATIONS)
        if rng.random() < 0.5 and footer_start < len(data):
            offset = rng.randrange(footer_start, len(data))
        else:
            offset = rng.randrange(0, max(1, len(data)))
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
    return bytes(data), changes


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


def explained(result, rules, original):
    if result.outcome in ("crash", "differ"):
        return False
    for part in result.outcome.split(","):
        if part in AGREEMENT or any(rule_matches(part, result.details, rule) for rule in rules):
            continue
        if part.startswith("peer") and original is not None and matches_original(result, original):
            continue
        return False
    return True


def cmd_mutate(args):
    rules = load_rules(args.rules)
    inputs = [(path, path.read_bytes()) for path in args.files]
    args.output.mkdir(parents=True, exist_ok=False)
    work = args.output / "cases"
    work.mkdir()
    originals = {path: dump_zarrow(args.zarrow, path, args.timeout) for path, _ in inputs}
    counts, unexplained, kept = {}, 0, {}
    deadline = time.monotonic() + args.duration if args.duration else None
    indices = [args.case] if args.case is not None else range(args.cases if args.cases else 1 << 62)
    total = 0
    for index in indices:
        if deadline and time.monotonic() > deadline:
            break
        rng = random.Random(f"{args.seed}:{index}")
        source, data = inputs[rng.randrange(len(inputs))]
        mutated, changes = mutate_bytes(data, rng)
        case = work / f"case-{index}.parquet"
        case.write_bytes(mutated)
        result = check_file(args, case)
        total += 1
        outcome = result.outcome
        counts[outcome] = counts.get(outcome, 0) + 1
        bad = outcome in ("crash", "differ") or not explained(result, rules, originals[source])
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
    work.rmdir()
    summary = {"seed": args.seed, "cases": total, "unexplained": unexplained, "outcomes": counts}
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
        sub.add_argument("--timeout", type=float, default=60)

    compare = commands.add_parser("compare")
    common(compare)
    compare.add_argument("--allow-unsupported", action="store_true")
    compare.add_argument("files", nargs="+", type=Path)
    conformance = commands.add_parser("conformance")
    common(conformance)
    conformance.add_argument("--corpus", type=Path, required=True)
    conformance.add_argument("--expected", type=Path, required=True)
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
    sys.exit(main())
