"""Files of other writers, read by zparq as by parquet-rs and PyArrow.

    read_check.py --zparq DUMP --parquet-rs DUMP FILE...
    read_check.py --zparq DUMP --parquet-rs DUMP --corpus DIR --expected TSV [--bless]

zparq must read each column whole as parquet-rs does, but for a file whose other outcome TSV
records with its reason (dumps.py has the outcomes). PyArrow must read the same values, nulls, and
levels in each column that it does not refuse. A file with the table beside it that it was written
from is right when every column is as PyArrow reads it, or as it was written. That zparq's other
paths read the same is what `validate paths` checks.

A run fails when an outcome changes, a file has no row, or a row no file. It counts the columns
whose values nobody confirms, since both other readers refuse them. --bless adds rows for new
files, but never for a crash or a difference: such a row is written by hand.
"""

import argparse
import collections
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).parent))  # python -I leaves it out
import dumps
from pyarrow_child import PyArrow


def read_tsv(path):
    rows = [line.split("\t") for line in path.read_text().splitlines() if line and not line.startswith("#")]
    return {name: outcome for name, outcome, *_ in rows}


def settled(path, reading, found):
    """Whether a file has its table beside it, and every column is as PyArrow reads it or as it was written."""
    return path.with_suffix(".arrow").exists() and bool(found) and len(found) == len(reading.zparq) and set(found.values()) <= {"agree", "written"}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--zparq", required=True, type=Path)
    parser.add_argument("--parquet-rs", required=True, type=Path)
    parser.add_argument("--corpus", type=Path)
    parser.add_argument("--expected", type=Path)
    parser.add_argument("--bless", action="store_true")
    parser.add_argument("files", nargs="*", type=Path)
    args = parser.parse_args()
    files = {str(path): path for path in args.files}
    recorded = dict.fromkeys(files, "pass")
    if args.corpus:
        files = {str(path.relative_to(args.corpus)): path for path in sorted(args.corpus.rglob("*.parquet"))}
        recorded = read_tsv(args.expected)
    pyarrow = PyArrow()
    outcomes, verdicts, failures, unconfirmed = collections.Counter(), collections.Counter(), 0, 0
    for name, path in files.items():
        reading = dumps.read(args.zparq, args.parquet_rs, path)
        outcomes[reading.outcome.split(":")[0]] += 1
        if name not in recorded and args.bless and reading.outcome not in ("crash", "differ"):
            with args.expected.open("a") as table:
                table.write(f"{name}\t{reading.outcome}\t\n")
            recorded[name] = reading.outcome
        found = pyarrow.verdicts(path, reading.zparq) if reading.zparq.status == "ok" else {}
        if settled(path, reading, found):
            recorded[name] = reading.outcome
        faults = [] if recorded.get(name) == reading.outcome else [f"{reading.outcome}, recorded is {recorded.get(name)}", *reading.details[:5]]
        if found is None:
            faults.append("PyArrow crashed or hung")
        else:
            verdicts.update(found.values())
            if reading.outcome != "differ":
                faults += [f"{dumps.place(key)}: PyArrow reads something else" for key, verdict in found.items() if verdict == "differ"]
        failures += bool(faults)
        alone = [key for key in reading.zparq.readable() if (found or {}).get(key) not in ("agree", "written") and not (key in reading.peer and reading.peer.line(key) == reading.zparq.line(key))]
        unconfirmed += len(alone)
        print("\n\t".join([f"{'FAIL' if faults else 'pass'}\t{reading.outcome}\t{name}", *faults, *([f"not confirmed: {', '.join(map(dumps.place, alone))}"] if alone else [])]))
    pyarrow.close()
    for name in recorded.keys() - files.keys():
        failures += 1
        print(f"FAIL\t{name} is recorded, and not in the corpus")
    if not files or not verdicts["agree"]:
        failures += 1
        print("FAIL\tnothing was compared")
    print(f"files={len(files)} failures={failures} unconfirmed={unconfirmed} " + " ".join(f"{name}={count}" for name, count in [*sorted(outcomes.items()), *(("PyArrow-" + name, count) for name, count in sorted(verdicts.items()))]))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
