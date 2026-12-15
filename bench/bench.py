"""Times zparq beside other Parquet readers and writers: one suite for each job of a user.

    python3 bench/bench.py run [SUITE...] [--case TEXT] [--rounds N]
    python3 bench/bench.py list

A tool is timed only when its output equals that of the others. Each case is one zebrac batch:
complete rounds of every tool in a changing order, on one core. Every run goes through
bench/usage.zig, which records its processor time and its peak memory. What a tool takes to
start, or to load the table that it writes, is measured in the same batch and taken away. Results
go to bench/results/SUITE.json, from which bench/report.py writes the pages.
"""

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import statistics
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from suites import ROOT, SUITES, TOOLS, WORK, ZPARQ  # noqa: E402

RESULTS = ROOT / "bench/results"
LOCK = "/var/tmp/zparq-real-time.lock"  # held by every timed run on this machine
LIMITS = ["systemd-run", "--user", "--scope", "-q", "-p", "CPUQuota=100%", "-p", "MemoryMax=8G", "--", "prlimit", "--core=1:1"]


class Failure(Exception):
    pass


def run(argv):
    argv = [str(part) for part in argv]
    done = subprocess.run(argv, capture_output=True, text=True, timeout=900, cwd=ROOT)
    if done.returncode:
        raise Failure(f"{shlex.join(argv)[-200:]}: exit {done.returncode}: {done.stderr.strip()[-300:]}")
    return done.stdout


def zig():
    return os.environ.get("ZPARQ_ZIG", "zig")


def usage_program():
    """bench/usage.zig, built when its source is newer."""
    source, program = ROOT / "bench/usage.zig", WORK / "usage"
    if not program.exists() or program.stat().st_mtime < source.stat().st_mtime:
        small = "-OReleaseSmall" if run([zig(), "version"]).startswith("0.16") else "-Osmall"
        run([zig(), "build-exe", source, small, "-fstrip", "-fsingle-threaded", "-target", "x86_64-linux-none", f"-femit-bin={program}"])
    return program


def content(part):
    """A program by its bytes, a script with those beside it, a data file by where it really is, and anything else as it is."""
    path = Path(str(part))
    if not path.is_file():
        return str(part)
    if path.suffix == ".parquet" or path.stat().st_size > 1 << 28:
        return os.path.realpath(path)
    files = sorted(path.parent.glob("*.py")) if path.suffix == ".py" else [path]
    return hashlib.sha256(b"".join(file.read_bytes() for file in files)).hexdigest()


def outputs(*commands):
    """What the commands print, one after the other. The output of a single one is kept until its
    program, its scripts, or its input change; more than one means that a file is written."""
    if len(commands) > 1:
        return "".join(run([*LIMITS, *command]) for command in commands)
    kept = WORK / "outputs" / hashlib.sha256("\0".join(map(content, commands[0])).encode()).hexdigest()[:32]
    if not kept.exists():
        text = run([*LIMITS, *commands[0]])
        kept.parent.mkdir(parents=True, exist_ok=True)
        kept.write_text(text)
    return kept.read_text()


def check(case):
    """The further numbers of each lane, once all lanes have given the same facts."""
    found = {lane: case.check(lane, outputs) for lane in case.lanes}
    reference = found[case.lanes[0]][0]
    for lane, (facts, _) in found.items():
        if facts != reference:
            where = next((f"{theirs} and not {ours}" for ours, theirs in zip(reference, facts) if ours != theirs), f"{len(facts)} lines and not {len(reference)}")
            raise Failure(f"{case.name}: {lane} gives {where[:240]}, as {case.lanes[0]} does")
    return {lane: numbers for lane, (_, numbers) in found.items()}


def batch(commands, rounds):
    """One zebrac batch: the least time of each command, since other work on the machine only
    adds to it, with the time of every round, its instructions, and its peak memory."""
    usage, folder = usage_program(), WORK / "batch"
    folder.mkdir(exist_ok=True)
    lanes = [folder / f"{index}.tsv" for index in range(len(commands))]
    for lane in lanes:
        lane.unlink(missing_ok=True)
    report = folder / "zebrac.json"
    lines = [shlex.join([str(usage), str(lane), *map(str, command)]) for lane, command in zip(lanes, commands)]
    run([*LIMITS, "zebrac", "--json", report, "-q", "--warmup", "1", "--min-samples", rounds, "--max-samples", rounds, "--", *lines])
    found = []
    for lane, result in zip(lanes, json.loads(report.read_text())["results"]):
        runs = [list(map(int, line.split("\t"))) for line in lane.read_text().splitlines()][1:]  # without the warm-up
        if len(runs) != rounds or result["failed_sample_count"]:
            raise Failure(f"{len(runs)} of {rounds} good runs of {result['command'][:200]}")
        found.append({
            "ms": min(run[1] for run in runs) / 1000,
            "rounds_ms": [round(run[1] / 1000, 1) for run in runs],
            "wall_ms": result["wall_time"]["min"] / 1e6,
            "instructions": result["instructions"]["median"],
            "peak_mib": statistics.median(run[0] for run in runs) / 1024,
        })
    return found


def measure(case, rounds):
    """The numbers of each lane, with its start taken away, which the same batch measures."""
    both = batch([command(lane) for command in (case.time, case.start) for lane in case.lanes], rounds)
    numbers = {}
    for lane, total, base in zip(case.lanes, both, both[len(case.lanes):]):
        numbers[lane] = {key: round(total[key] - base[key], 2) for key in ("ms", "wall_ms")}
        numbers[lane].update(start_ms=round(base["ms"], 2), rounds_ms=total["rounds_ms"])
        numbers[lane]["instructions"] = round(total["instructions"] - base["instructions"])
        if not case.loads:  # the table that was loaded is the larger part of the peak
            numbers[lane]["peak_mib"] = round(total["peak_mib"], 1)
    return numbers


def machine():
    model = next(line.split(":")[1] for line in Path("/proc/cpuinfo").read_text().splitlines() if line.startswith("model name"))
    return {"processor": re.sub(r" \d+-Core Processor", "", model).strip(), "zig": run([zig(), "version"]).strip(), "tools": {name: tool.version for name, tool in TOOLS.items() if tool.version}}


def revision():
    """The last commit that changed src/, which a case is a measurement of."""
    changed = run(["git", "status", "--porcelain", "--", "src"]).strip()
    return run(["git", "log", "-1", "--format=%h", "--", "src"]).strip() + (" with changes" if changed else "")


def as_text(stored):
    """The results as JSON with one line for each lane."""
    cases = []
    for name, case in stored.items():
        lanes = ",\n".join(f"    {json.dumps(lane)}: {json.dumps(numbers)}" for lane, numbers in case["lanes"].items())
        about = json.dumps({key: value for key, value in case.items() if key != "lanes"})
        cases.append(f'  {json.dumps(name)}: {about[:-1]}, "lanes": {{\n{lanes}\n  }}}}')
    return f'{{\n "machine": {json.dumps(machine())},\n "cases": {{\n' + ",\n".join(cases) + "\n }\n}\n"


def run_suite(name, rounds, wanted):
    path, cases = RESULTS / f"{name}.json", SUITES[name][1]
    stored = json.loads(path.read_text())["cases"] if path.exists() else {}
    for case in cases:
        if wanted and wanted not in case.name:
            continue
        if hasattr(case, "prepare"):
            case.prepare(outputs)
        more = check(case)
        rounds_of_case = getattr(case, "rounds", rounds)
        lanes = measure(case, rounds_of_case)
        for lane in case.lanes:
            lanes[lane].update(more[lane])
        for out in WORK.glob("*.parquet"):
            out.unlink()
        stored[case.name] = {"input": case.about, "zparq": revision(), "rounds": rounds_of_case, "lanes": lanes}
        print(f"{name} {case.name}: " + ", ".join(f"{lane} {numbers['ms']:.0f}" for lane, numbers in lanes.items()) + " ms", flush=True)
        stored = {case.name: stored[case.name] for case in cases if case.name in stored}
        RESULTS.mkdir(exist_ok=True)
        path.write_text(as_text(stored))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    runs = commands.add_parser("run")
    runs.add_argument("suites", nargs="*", metavar="SUITE", help=", ".join(SUITES))
    runs.add_argument("--case", help="only the cases whose name holds this text")
    runs.add_argument("--rounds", type=int, default=5)
    commands.add_parser("list")
    args = parser.parse_args()
    if args.command == "list":
        for name, (title, cases) in SUITES.items():
            print(f"{name}: {title}")
            for case in cases:
                print(f"    {case.name}: {case.about}; {', '.join(case.lanes)}")
        return 0
    if not ZPARQ.exists():
        raise SystemExit(f"{ZPARQ} is missing; bench/README.md says how to build it")
    WORK.mkdir(parents=True, exist_ok=True)
    with open(LOCK, "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        for name in args.suites or SUITES:
            try:
                run_suite(name, args.rounds, args.case)
            except Failure as error:
                print(f"FAIL {name} {error}")
                return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
