"""The values of seven other readers on the real-world corpus, for `validation/run.sh peers`.

    peer-python -I -B real_peers.py --zparq BIN --bin DIR --real DIR --corpus TSV --tier TIER --peers-table TSV

Each file of the chosen tier is read as Arrow batches of every column, by zparq-stream and by
Arrow C++, parquet-rs, PyArrow, DuckDB, Polars, DataFusion, and ClickHouse, whose programs
tools/install.sh installs. The row count and the digest of every column must be equal. The
outcome of each reader is recorded in validation/real/peers.tsv: `pass`, `differs` for a reason
given there, or `unsupported:nested`, since the digests cover flat columns only. bench/ times
the same readers.
"""

import argparse
import os
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from real_data import Failure  # noqa: E402

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

SCRIPTS = Path(__file__).resolve().parents[2] / "tools/peers/py"
TIERS = ["quick", "standard", "full"]
TIMEOUT = 1800


def peer_commands(bin_dir):
    """The command of each reader that prints the digests of a file, but for the file."""
    python = [sys.executable, "-I", "-B"]
    return {
        "arrow-cpp": [bin_dir / "arrow-cpp-stream", "--digest"],
        "parquet-rs": [bin_dir / "parquet-rs-stream", "--digest"],
        **{name: [*python, SCRIPTS / f"{name}_stream.py", "--digest"] for name in ("pyarrow", "duckdb", "polars", "datafusion")},
        "clickhouse": [*python, SCRIPTS / "clickhouse_stream.py", "--clickhouse", bin_dir / "clickhouse-local"],
    }


def table_rows(path):
    """The rows of a tab-separated table without its comments, each a list of fields."""
    return [line.split("\t") for line in Path(path).read_text().splitlines() if line.strip() and not line.startswith("#")]


def tier_files(corpus, tier):
    """The corpus files of the tier and of the tiers before it, in corpus order."""
    chosen = set(TIERS[: TIERS.index(tier) + 1])
    return [row[0] for row in table_rows(corpus) if row[0] != "file" and row[3] in chosen]


def digests(command, path):
    """The row count and the FIELD lines that a reader prints for a file."""
    proc = subprocess.run([*map(str, command), str(path)], capture_output=True, text=True, timeout=TIMEOUT)
    lines = proc.stdout.splitlines()
    if proc.returncode or not lines or not lines[0].startswith("pass rows="):
        raise Failure(f"exit {proc.returncode}: {(lines[:1] or [proc.stderr.strip()[-300:]])[0]}")
    return [lines[0].split()[1], *lines[1:]]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--zparq", type=Path, required=True, help="zparq-stream, ReleaseFast")
    parser.add_argument("--bin", type=Path, required=True, help="tools/bin, where the peers are published")
    parser.add_argument("--real", type=Path, required=True, help="the corpus directory")
    parser.add_argument("--corpus", type=Path, required=True, help="the corpus table, corpus.tsv")
    parser.add_argument("--tier", choices=TIERS, required=True, help="the files of this tier and the ones before it")
    parser.add_argument("--peers-table", type=Path, required=True, help="validation/real/peers.tsv")
    args = parser.parse_args()
    recorded = {(row[0], row[1]): row[2] for row in table_rows(args.peers_table)}
    problems = checks = 0
    for name in tier_files(args.corpus, args.tier):
        path = args.real / name
        nested = any(pa.types.is_nested(kind) for kind in pq.read_schema(path).types)
        reference = None if nested else digests([args.zparq, "--digest"], path)
        for peer, command in peer_commands(args.bin).items():
            checks += 1
            try:
                found = "unsupported:nested" if nested else "pass" if digests(command, path) == reference else "differs"
                if found != recorded.get((name, peer)):
                    raise Failure(f"{found}, recorded {recorded.get((name, peer))}")
                print(f"PASS {name} {peer}: {found}", flush=True)
            except Failure as error:
                problems += 1
                print(f"FAIL {name} {peer}: {error}", flush=True)
    print(f"checks={checks} failures={problems}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
