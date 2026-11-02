"""Check that the record dump writes the same bytes as the whole-column dump.

A record object joins every batch of its leaf within a row group, so with the
same layout it must equal the spaced object of that leaf exactly. The check
compares whole dump outputs line by line, at the default batch size and at
each size given, and needs neither PyArrow nor a peer.

  record_identity.py --dump DUMP [--record-rows N]... FILE...
"""

import argparse
import subprocess
from pathlib import Path
import sys


def dump(binary, path, layout, timeout):
    """The dump's exit status and its output lines."""
    result = subprocess.run([str(binary), str(path), "file", layout], capture_output=True, text=True, timeout=timeout)
    return result.returncode, result.stdout.splitlines()


def first_difference(expected, actual):
    """Describes the first line where two dump outputs differ, or returns None."""
    for number, (a, b) in enumerate(zip(expected, actual), 1):
        if a != b:
            return f"line {number} differs"
    if len(expected) != len(actual):
        return f"{len(expected)} lines, not {len(actual)}"
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dump", required=True, type=Path)
    parser.add_argument("--record-rows", type=int, action="append", default=[],
                        help="check a batch of at most N root records (repeatable); the default batch is always checked")
    parser.add_argument("--timeout", type=float, default=60)
    parser.add_argument("files", nargs="+", type=Path)
    args = parser.parse_args()
    modes = ["record", *(f"record:{rows}" for rows in args.record_rows)]
    failures = 0
    for path in args.files:
        expected = dump(args.dump, path, "spaced", args.timeout)
        for mode in modes:
            actual = dump(args.dump, path, mode, args.timeout)
            if expected[0] != actual[0]:
                difference = f"exit status {expected[0]} != {actual[0]}"
            else:
                difference = first_difference(expected[1], actual[1])
            if difference:
                failures += 1
                print(f"FAIL\t{mode}\t{path}\t{difference}")
            else:
                print(f"pass\t{mode}\t{path}\t{len(actual[1])} objects")
    print(f"files={len(args.files)} modes={len(modes)} failures={failures}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
