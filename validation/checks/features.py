"""Check that every feature in conformance/features.tsv is backed by checks
that exist: the full name of exactly one unit test, a fixture, a corpus file
recorded as passing, or a validation stage. A unit reference must equal a test
name exactly, so a renamed test fails the check instead of matching another.

  features.py ROOT
"""

from pathlib import Path
import re
import sys

STAGES = {"selftest", "tools-check", "tools-test", "unit-budget", "unit-seeds", "unit-baseline", "values", "oracles", "stream", "rows", "interop", "writer",
          "records", "layout", "ingestion", "leaks", "random", "random-peers", "sources", "allocators", "corrupt", "consumer", "conformance", "corpus-leaks",
          "corpus-corrupt", "corpus-sources", "mutate", "coverage", "record-values", "record-tiny", "record-identity",
          "record-oracles", "record-oracles-tiny", "leak-control", "conformance-record", "shapes", "shapes-record", "shapes-values", "shapes-ipc", "shapes-written",
          "single-stream", "corpus-single-stream", "real-values", "real-memory", "real-time", "real-work",
          "real-dictionary-values", "real-dictionary-cost", "record-writer", "ipc", "real-peers-values", "real-peers"}


def main(root):
    root = Path(root)
    names = []
    for path in [*root.glob("src/**/*.zig"), *root.glob("tests/**/*.zig")]:
        names += re.findall(r'^test "([^"]+)"', path.read_text(), re.MULTILINE)
    recorded = {}
    for line in (root / "validation/conformance/expected.tsv").read_text().splitlines():
        if line and not line.startswith("#"):
            fields = line.split("\t")
            recorded[fields[0]] = fields[1]
    problems, features = [], 0
    for number, line in enumerate((root / "validation/conformance/features.tsv").read_text().splitlines(), 1):
        if not line or line.startswith("#"):
            continue
        feature, *references = line.split("\t")
        features += 1
        if not references:
            problems.append(f"line {number}: {feature}: no reference")
        for reference in references:
            kind, _, value = reference.partition(":")
            if kind == "unit":
                matches = [name for name in names if name == value]
                if len(matches) != 1:
                    problems.append(f"line {number}: {reference}: names {len(matches)} tests")
            elif kind == "fixture":
                if not (root / "tests/data" / value).is_file():
                    problems.append(f"line {number}: {reference}: no such fixture")
            elif kind == "conf":
                outcome = recorded.get(value)
                if outcome is None:
                    problems.append(f"line {number}: {reference}: not in the corpus record")
                elif outcome != "pass" and "not supported yet" not in feature:
                    problems.append(f"line {number}: {reference}: recorded {outcome}, not pass")
            elif kind == "validation":
                if value not in STAGES:
                    problems.append(f"line {number}: {reference}: no such stage")
            else:
                problems.append(f"line {number}: {reference}: unknown reference kind")
    for problem in problems:
        print(f"FAIL\t{problem}")
    print(f"features={features} problems={len(problems)}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "."))
