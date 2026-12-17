"""Damaged files, read by zparq and judged by the other readers.

    fuzz_check.py --validate BIN --zparq DUMP --parquet-rs DUMP --rules TSV --directory DIR
                  --seed N --seconds S [--part K/N] FILE...

`validate fuzz` reads damaged copies of the files for S seconds. DIR gets some of those from which
it read a column otherwise than from the undamaged file. Each one must be explained: the others
read it alike, or a rule names the reason why one of them does not, and the values of zparq are
still those of another reader. A crash of zparq is never explained.
"""

import argparse
import collections
import functools
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).parent))  # python -I leaves it out
import dumps
from pyarrow_child import PyArrow

AGREEMENT = {"pass", "both-reject", "both-column-error"}
LARGEST = 65_536


def read_rules(path):
    """Rows of an outcome, or the start of one before a *, a text of the details, or - for any, and the reason."""
    return [line.split("\t")[:2] for line in path.read_text().splitlines() if line and not line.startswith("#")]


def ruled(part, details, rules):
    return any((part.startswith(outcome[:-1]) if outcome.endswith("*") else part == outcome) and (text == "-" or any(text in line for line in details)) for outcome, text in rules)


def explained(reading, rules, original, verdicts, refused_fields):
    """Whether a case is a known difference of the readers and no fault of zparq.

    `original` is zparq's dump of the undamaged file, `verdicts` gives those of PyArrow by column, or
    None when it died, and `refused_fields` the top-level fields of which the default reader makes
    no arrays. A column is vouched for when it is as in the undamaged file, or PyArrow reads it
    alike. It is too when parquet-rs reads it as zparq does, or died, and the default reader
    refuses its field, so that no record holds a value of it."""
    parts = [part for part in reading.outcome.split(",") if part not in AGREEMENT]
    if not parts:
        return True
    if reading.outcome == "crash":
        return False
    ours, theirs = reading.zparq, reading.peer
    readable = ours.readable()

    def as_before(key):
        return key in original and original.line(key) == ours.line(key)

    def vouched(key):
        found = (verdicts() or {}).get(key)
        if found == "agree" or found == "refused" and as_before(key):
            return True
        alike = key in theirs and theirs.line(key) == ours.line(key) or found == "refused" and "peer-crash" in parts
        return found is not None and alike and ours[key]["path"][0] in refused_fields()

    unchanged = all(map(as_before, readable))
    agreed = functools.cache(lambda: bool(readable) and verdicts() is not None and all(verdicts()[key] == "agree" for key in readable))
    return all(agreed() if part == "differ" else part.startswith("peer") and (unchanged or agreed()) or ruled(part, reading.details, rules) and (unchanged or verdicts() is not None and all(map(vouched, readable)))
               for part in parts)


def fuzz(args, part):
    """Runs the campaign. A larger file repeats what the small ones hold, and takes the time of many of them."""
    files = [str(path) for path in args.files if path.stat().st_size <= LARGEST]
    options = ["--seed", args.seed, "--seconds", args.seconds, "--part", args.part, "--keep", str(args.directory)]
    done = subprocess.run([args.validate, "fuzz", *options, *files], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    print(done.stdout.decode("utf-8", "replace")[-4000:], end="")
    if done.returncode > 1:
        case = (args.directory / f"at-{part}").read_text().strip()
        print(f"FAIL\tcase {case} ended the reader with status {done.returncode}; again with: validate fuzz --seed {args.seed} --case {case} {' '.join(files)}")
    return done.returncode


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--validate", required=True)
    parser.add_argument("--zparq", required=True)
    parser.add_argument("--parquet-rs", required=True)
    parser.add_argument("--rules", required=True, type=Path)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--seed", required=True)
    parser.add_argument("--seconds", default="10")
    parser.add_argument("--part", default="0/1")
    parser.add_argument("files", nargs="+", type=Path)
    args = parser.parse_args()
    args.directory.mkdir(parents=True, exist_ok=True)
    part = args.part.split("/")[0]
    status = fuzz(args, part)
    rules = read_rules(args.rules)
    pyarrow = PyArrow()
    original = functools.cache(lambda source, mode: dumps.Dump(args.zparq, source, mode))
    counts, numbers, unexplained = collections.Counter(), [], 0
    for line in (args.directory / f"cases-{part}.tsv").read_text().splitlines():
        number, source, reads, changes = line.split("\t")
        numbers.append(number)
        if source.endswith(".arrow"):
            case = args.directory / f"case-{number}.arrow"
            verdict, reason = pyarrow.ipc(case, case.with_suffix(".out")) or ("peer-crash", "PyArrow crashed or hung")
            counts[f"ipc-{verdict}"] += 1
            if verdict in ("invalid", "differ"):
                unexplained += 1
                print(f"FAIL\t{case}\tipc\t{verdict}\t{Path(source).name} {changes}\n\t{reason}")
            continue
        case = args.directory / f"case-{number}.parquet"
        peer = dumps.Dump(args.parquet_rs, case)
        for mode in ("columns", "records") if reads == "both" else (reads,):
            reading = dumps.read(args.zparq, args.parquet_rs, case, mode, peer)
            counts[reading.outcome] += 1
            verdicts = functools.cache(lambda: pyarrow.verdicts(case, reading.zparq))
            refused_fields = functools.cache(lambda: {column["path"][0] for column in dumps.Dump(args.zparq, case, "assembled").values()})
            if not explained(reading, rules, original(source, mode), verdicts, refused_fields):
                unexplained += 1
                print("\n\t".join([f"FAIL\t{case}\t{mode}\t{reading.outcome}\t{Path(source).name} {changes}", *reading.details[:3]]))
    pyarrow.close()
    if not numbers:
        print("FAIL\tno case reached the other readers")
    print(f"judged={len(numbers)} readings={counts.total()} unexplained={unexplained} " + " ".join(f"{name}={count}" for name, count in counts.most_common(8)))
    if status or unexplained or not numbers:
        return 1
    for number in numbers:
        for path in args.directory.glob(f"case-{number}.*"):
            path.unlink()
    return 0


if __name__ == "__main__":
    sys.exit(main())
