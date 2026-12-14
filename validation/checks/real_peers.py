"""Peers on the real-world corpus, for `validation/run.sh peers`.

Each file of the chosen tier is read as full-file Arrow batches of every column,
by zparq-stream and by each peer of tools/peers: Arrow C++, parquet-rs, PyArrow,
DuckDB, Polars, DataFusion, and ClickHouse. The peers are the programs and
scripts that tools/install.sh checks. A file that zparq-stream refuses (nested
fields have no digest) is recorded as refused for every peer and is not timed.

    peer-python -I -B real_peers.py values --zparq BIN --bin DIR --real DIR \\
                    --corpus TSV --tier TIER --expected TSV --peers-table TSV
    peer-python -I -B real_peers.py time   --zparq BIN --bin DIR --real DIR \\
                    --corpus TSV --tier TIER --expected TSV --peers-table TSV [--rounds N]
    peer-python -I -B real_peers.py time   ... --default-threads

values: each peer's digests, per file, against zparq-stream's: the row count
and every FIELD line must be equal. Each peer's outcome is recorded in
validation/real/peers.tsv, and a refusal is recorded as the refusal's text.

time: one thread each. The readers run in an order that rotates from round to
round, in one batch, so their ratios compare within the batch. A run's time is
its processor time, user and system, so that other work on the machine does not
count. Each reader's startup, measured on a small generated file, is subtracted.
Gated: each peer's time ratio to zparq lies between its recorded bounds, its
peak memory stays under its recorded ratio, and zparq's time stays under the
recorded ratio to the fastest peer (validation/real/expected.tsv,
fastest_ratio_max).

time --default-threads: the same runs with each tool's own thread count, by the
wall clock. Report only; the caller sets the CPU quota the tools may use.

Peak memory is the high-water mark of each process, interpreter and libraries
included.
"""

import argparse
import os
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from real_data import Failure  # noqa: E402
from timing import ratio_text, seconds_text, sampled  # noqa: E402

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

PEERS_DIR = Path(__file__).resolve().parents[2] / "tools" / "peers"
PY_DIR = PEERS_DIR / "py"
TIERS = ["quick", "standard", "full"]
BATCH_ROWS = 65_536
TIMEOUT = 1800


class Peer:
    """One reader: time(path) and default(path) are argv lists for the timed runs, digest(path) for values."""

    def __init__(self, name, time, digest, default=None, prints=True):
        self.name = name
        self.time = time
        self.digest = digest
        self.default = default or time
        self.prints = prints

    def ok(self, run):
        if run.returncode:
            return False
        return not self.prints or any(line.startswith("pass ") for line in run.output.splitlines())


def peer_table(bin_dir, zparq):
    bin_dir = Path(bin_dir)
    python = sys.executable
    clickhouse = str(bin_dir / "clickhouse-local")

    def script(name, *flags):
        return lambda path: [python, "-I", "-B", str(PY_DIR / name), *flags, str(path)]

    def program(name, *flags):
        return lambda path: [str(bin_dir / name), *flags, str(path)]

    def clickhouse_time(one_thread):
        def argv(path):
            # `max_threads` alone leaves the Parquet input format parsing on its own pool.
            head = [clickhouse, "--max_threads", "1", "--max_parsing_threads", "1"] if one_thread else [clickhouse]
            query = f"SELECT * FROM file('{path}', Parquet) FORMAT Null"
            settings = ["--input_format_parquet_preserve_order", "1", "--input_format_parquet_max_block_size", str(BATCH_ROWS)]
            return head + settings + ["--query", query]

        return argv

    return [
        Peer(
            "zparq",
            lambda path: [str(zparq), str(path)],
            lambda path: [str(zparq), "--digest", str(path)],
        ),
        Peer(
            "arrow-cpp",
            program("arrow-cpp-stream"),
            program("arrow-cpp-stream", "--digest"),
            default=program("arrow-cpp-stream", "--default-threads"),
        ),
        Peer("parquet-rs", program("parquet-rs-stream"), program("parquet-rs-stream", "--digest")),
        Peer(
            "pyarrow",
            script("pyarrow_stream.py"),
            script("pyarrow_stream.py", "--digest"),
            default=script("pyarrow_stream.py", "--default-threads"),
        ),
        Peer(
            "duckdb",
            script("duckdb_stream.py"),
            script("duckdb_stream.py", "--digest"),
            default=script("duckdb_stream.py", "--default-threads"),
        ),
        Peer(
            "polars",
            script("polars_stream.py"),
            script("polars_stream.py", "--digest"),
            default=script("polars_stream.py", "--default-threads"),
        ),
        Peer(
            "datafusion",
            script("datafusion_stream.py"),
            script("datafusion_stream.py", "--digest"),
            default=script("datafusion_stream.py", "--default-threads"),
        ),
        Peer(
            "clickhouse",
            clickhouse_time(one_thread=True),
            lambda path: [python, "-I", "-B", str(PY_DIR / "clickhouse_stream.py"), "--clickhouse", clickhouse, str(path)],
            default=clickhouse_time(one_thread=False),
            prints=False,
        ),
    ]


def table_rows(path):
    """The rows of a tab-separated table without its comments, each a list of fields."""
    rows = []
    for line in Path(path).read_text().splitlines():
        if line.strip() and not line.startswith("#"):
            rows.append(line.split("\t"))
    return rows


def tier_files(corpus, tier):
    """The corpus files of the tier and of the tiers before it, in corpus order."""
    chosen = set(TIERS[: TIERS.index(tier) + 1])
    return [row[0] for row in table_rows(corpus) if row[0] != "file" and row[3] in chosen]


def is_flat(path):
    """True when no top-level field is nested: the digests, and so the peers, cover flat columns only."""
    return not any(pa.types.is_nested(kind) for kind in pq.read_schema(path).types)


NESTED = "unsupported:nested"


def rows_count(line):
    return next(token for token in line.split() if token.startswith("rows="))


def digest_outcome(peer, path):
    """The digests of one reader: ("pass", lines), or ("refused", the reader's error name)."""
    proc = subprocess.run(peer.digest(path), capture_output=True, text=True, timeout=TIMEOUT)
    if proc.returncode:
        raise Failure(f"exit {proc.returncode}: {proc.stderr.strip()[-300:]}")
    lines = proc.stdout.splitlines()
    if lines and lines[0].startswith("pass rows="):
        return "pass", lines
    if lines and lines[0].startswith("refused "):
        return "refused", lines[0].split(" ", 1)[1]
    raise Failure(f"unexpected output: {lines[:1]!r}")


def recorded_outcomes(path):
    return {(row[0], row[1]): row[2] for row in table_rows(path)}


def stage_values(args, peers):
    """Each peer's outcome against zparq-stream's digests; the outcome must be the recorded one."""
    zparq, others = peers[0], peers[1:]
    recorded = recorded_outcomes(args.peers_table)
    problems = checks = 0
    for name in tier_files(args.corpus, args.tier):
        path = args.real / name
        if not is_flat(path):
            for peer in others:
                key = f"{name} {peer.name}"
                if recorded.get((name, peer.name)) == NESTED:
                    checks += 1
                    print(f"PASS {key}: {NESTED} as recorded; not measured")
                else:
                    problems += 1
                    print(f"FAIL {key}: outcome {NESTED}, recorded {recorded.get((name, peer.name))}")
            continue
        try:
            zparq_outcome, reference = digest_outcome(zparq, path)
        except Failure as error:
            problems += 1
            print(f"FAIL {name} zparq: {error}")
            continue
        if zparq_outcome == "refused":
            outcome = f"refused:{reference}"
            for peer in others:
                key = f"{name} {peer.name}"
                if recorded.get((name, peer.name)) == outcome:
                    checks += 1
                    print(f"PASS {key}: {outcome} as recorded; not measured")
                else:
                    problems += 1
                    print(f"FAIL {key}: outcome {outcome}, recorded {recorded.get((name, peer.name))}")
            continue
        for peer in others:
            key = f"{name} {peer.name}"
            try:
                outcome, lines = digest_outcome(peer, path)
                if outcome != "pass":
                    raise Failure(f"refused: {lines}")
                outcome = "pass" if rows_count(lines[0]) == rows_count(reference[0]) and lines[1:] == reference[1:] else "differs"
                if (name, peer.name) not in recorded:
                    raise Failure(f"not recorded in peers.tsv (measured {outcome})")
                if outcome != recorded[(name, peer.name)]:
                    raise Failure(f"outcome {outcome}, recorded {recorded[(name, peer.name)]}")
                print(f"PASS {key}: {outcome}, {len(lines) - 1} FIELD lines against zparq-stream's")
                checks += 1
            except Failure as error:
                problems += 1
                print(f"FAIL {key}: {error}")
    print(f"checks={checks} failures={problems}")
    return 1 if problems else 0


def startup_fixture(directory):
    """A small file of common column types that every reader accepts, for each reader's startup."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    rows = range(1_000)
    table = pa.table(
        {
            "id": pa.array(rows, pa.int64()),
            "amount": pa.array([None if i % 7 == 0 else i * 0.5 for i in rows], pa.float64()),
            "flag": pa.array([i % 2 == 0 for i in rows], pa.bool_()),
            "label": pa.array([f"v{i % 50}" for i in rows], pa.string()),
            "day": pa.array([i % 365 for i in rows], pa.date32()),
            "stamp": pa.array([i * 1000 for i in rows], pa.timestamp("us")),
        }
    )
    path = Path(directory) / "startup.parquet"
    pq.write_table(table, path, row_group_size=500)
    return path


def seconds_of(run, default):
    """Processor time with one thread, and the wall clock with a reader's own threads."""
    return run.wall if default else run.processor


def startup_of(peer, fixture, default, runs=3):
    """The median time of the reader on the small fixture: its startup."""
    times = []
    for _ in range(runs):
        run = sampled((peer.default if default else peer.time)(fixture))
        if not peer.ok(run):
            raise Failure(f"{peer.name} failed on the startup fixture")
        times.append(seconds_of(run, default))
    return statistics.median(times)


def time_file(peers, path, rounds, startup, default):
    """Median time (startup removed) and median peak per reader, over the rotating rounds."""
    times = {peer.name: [] for peer in peers}
    peaks = {peer.name: [] for peer in peers}
    for round_ in range(rounds):
        start = round_ % len(peers)
        for peer in peers[start:] + peers[:start]:
            run = sampled((peer.default if default else peer.time)(path))
            if not peer.ok(run):
                raise Failure(f"{peer.name} failed in round {round_}: exit {run.returncode}")
            if not run.rss_kib:
                raise Failure(f"{peer.name} ended before its first sample; the peak is not measured")
            times[peer.name].append(seconds_of(run, default) - startup[peer.name])
            peaks[peer.name].append(run.peak_kib)
    return {name: (statistics.median(times[name]), statistics.median(peaks[name])) for name in times}


def report(path, summary, names):
    """Prints the table of one file; returns zparq's time over the fastest peer's."""
    zparq_time, zparq_peak = summary["zparq"]
    print(path.name)
    print(f"  {'reader':<12}{'time s':>9}{'ratio':>8}{'peak MiB':>10}{'peak ratio':>12}")
    for name in names:
        seconds, peak = summary[name]
        print(
            f"  {name:<12}{seconds_text(seconds):>9}{ratio_text(seconds / zparq_time):>8}"
            f"{peak // 1024:>10}{ratio_text(peak / zparq_peak):>12}"
        )
    fastest = min(summary[name][0] for name in names if name != "zparq")
    print(f"  zparq over the fastest peer: {ratio_text(zparq_time / fastest)}")
    return zparq_time / fastest


def stage_time(args, peers):
    recorded = recorded_outcomes(args.peers_table)
    names = [peer.name for peer in peers]
    scratch = Path(tempfile.mkdtemp(prefix="zparq-real-peers.", dir="/var/tmp"))
    try:
        fixture = startup_fixture(scratch)
        startup = {peer.name: startup_of(peer, fixture, args.default_threads) for peer in peers}
    except Failure as error:
        print(f"FAIL startup: {error}")
        return 1
    finally:
        for path in scratch.glob("*.parquet"):
            path.unlink()
        scratch.rmdir()
    return measure(args, peers, startup, recorded, names)


def measure(args, peers, startup, recorded, names):
    bounds = {(row[0], row[1]): row[3:] for row in table_rows(args.peers_table)}
    measured = []
    for name in tier_files(args.corpus, args.tier):
        if not is_flat(args.real / name):
            print(f"SKIP {name}: nested fields, no digest for the peers; not timed")
        elif recorded.get((name, peers[1].name), "").startswith("refused:"):
            print(f"SKIP {name}: refused as recorded; not timed")
        elif bounds.get((name, peers[1].name), ["-"])[0] == "-":
            print(f"SKIP {name}: too short to time as recorded (its time is within the startup's noise)")
        else:
            measured.append(name)
    if args.default_threads:
        failed = 0
        for name in measured:
            try:
                report(args.real / name, time_file(peers, args.real / name, args.rounds, startup, default=True), names)
            except Failure as error:
                failed += 1
                print(f"FAIL {name}: {error}")
        print("report only: no bound applies to the default-threads pass")
        return 1 if failed else 0

    fastest_max = {row[0]: row[5] for row in table_rows(args.expected)}
    peer_bounds = bounds
    problems = checks = 0
    for name in measured:
        path = args.real / name
        try:
            summary = time_file(peers, path, args.rounds, startup, default=False)
            fastest_ratio = report(path, summary, names)
            bound = fastest_max.get(name, "-")
            if bound == "-":
                raise Failure("no fastest-peer bound in expected.tsv")
            if fastest_ratio > float(bound):
                raise Failure(f"zparq {ratio_text(fastest_ratio)} times the fastest peer, over {bound}")
            print(f"PASS {name}: zparq {ratio_text(fastest_ratio)} times the fastest peer (max {bound})")
            checks += 1
        except Failure as error:
            problems += 1
            print(f"FAIL {name}: {error}")
            continue
        # Each peer is checked on its own, so one peer out of its bounds does not
        # hide another's.
        zparq_time, zparq_peak = summary["zparq"]
        for peer in peers[1:]:
            key = f"{name} {peer.name}"
            if peer_bounds.get((name, peer.name), ["-"])[0] == "-":
                problems += 1
                print(f"FAIL {key}: no bounds recorded in peers.tsv")
                continue
            low, high, peak_max = peer_bounds[(name, peer.name)]
            seconds, peak = summary[peer.name]
            ratio = seconds / zparq_time
            peak_ratio = peak / zparq_peak
            wrong = []
            if not float(low) <= ratio <= float(high):
                wrong.append(f"time ratio {ratio_text(ratio)} outside the recorded {low} to {high}")
            if peak_ratio > float(peak_max):
                wrong.append(f"peak ratio {ratio_text(peak_ratio)} over the recorded {peak_max}")
            if wrong:
                problems += 1
                print(f"FAIL {key}: {'; '.join(wrong)}")
                continue
            print(f"PASS {key}: time ratio {ratio_text(ratio)} ({low} to {high}), peak ratio {ratio_text(peak_ratio)} (max {peak_max})")
            checks += 1
    print(f"checks={checks} failures={problems}")
    return 1 if problems else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="stage", required=True)
    values = commands.add_parser("values")
    timed = commands.add_parser("time")
    for sub in (values, timed):
        sub.add_argument("--zparq", type=Path, required=True, help="zparq-stream, ReleaseFast")
        sub.add_argument("--bin", type=Path, required=True, help="tools/bin, where the peers are published")
        sub.add_argument("--real", type=Path, required=True, help="the corpus directory")
        sub.add_argument("--corpus", type=Path, required=True, help="the corpus table, corpus.tsv")
        sub.add_argument("--tier", choices=TIERS, required=True, help="the files of this tier and the ones before it")
        sub.add_argument("--expected", type=Path, required=True, help="validation/real/expected.tsv")
        sub.add_argument("--peers-table", type=Path, required=True, help="validation/real/peers.tsv")
    timed.add_argument("--rounds", type=int, default=3)
    timed.add_argument("--default-threads", action="store_true", help="each tool's own threads; report only")
    args = parser.parse_args()
    peers = peer_table(args.bin, args.zparq)
    if args.stage == "values":
        return stage_values(args, peers)
    return stage_time(args, peers)


if __name__ == "__main__":
    sys.exit(main())
