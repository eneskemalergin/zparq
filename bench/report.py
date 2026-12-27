"""Writes the benchmark tables in README.md, bench/README.md, and the wiki from bench/results/.

    python3 bench/report.py            write them
    python3 bench/report.py --check    fail if a table does not match the results

A table stands between `<!-- bench: NAME -->` and `<!-- bench end -->`. Only the text between these
two comments is replaced.
"""

import json
from math import exp, log
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from suites import ROOT, SUITES, TOOLS  # noqa: E402

PAGES = ["README.md", "bench/README.md", "wiki/Performance.md", "wiki/Codecs-and-Encodings.md"]
CODECS = {"uncompressed": "none", "snappy": "Snappy", "lz4_raw": "LZ4_RAW", "gzip": "Gzip", "zstd-1": "Zstd 1", "zstd-3": "Zstd 3", "zstd-9": "Zstd 9", "brotli-4": "Brotli 4", "zstd-3-auto": "Zstd 3 + auto"}


def results(suite):
    return json.loads((ROOT / f"bench/results/{suite}.json").read_text())


def cases(suite):
    """The lanes of each case, by the name of the case."""
    return {name: case["lanes"] for name, case in results(suite)["cases"].items()}


def mean(values):
    """The geometric mean, so that a ratio and its inverse average to inverse values."""
    values = list(values)
    return exp(sum(map(log, values)) / len(values))


def table(head, rows):
    """A Markdown table of text cells: names, such as those of the first column, to the left, and numbers to the right."""
    cells = [head, *rows]
    width = [max(map(len, column)) for column in zip(*cells)]
    left = [i == 0 or not re.match(r"[\d-]", cell) for i, cell in enumerate(rows[0])]
    def line(row):
        return "| " + " | ".join(cell.ljust(w) if l else cell.rjust(w) for cell, w, l in zip(row, width, left)) + " |"
    rule = "| " + " | ".join("-" * w if l else "-" * (w - 1) + ":" for w, l in zip(width, left)) + " |"
    return "\n".join([line(cells[0]), rule, *map(line, cells[1:])])


def number(value):
    """Three significant digits below 1,000, and whole numbers above."""
    return f"{value:,.0f}" if value >= 100 else f"{value:.1f}" if value >= 10 else f"{value:.2f}"


def tools_of(found):
    """The tools that take part in any of the cases, in the order of the bench."""
    return [name for name in TOOLS if any(name in lanes for lanes in found.values())]


def times(suite):
    """zparq's milliseconds, and the time of every other tool as a multiple of them."""
    found = cases(suite)
    others = [tool for tool in tools_of(found) if tool != "zparq"]
    ratio = lambda lanes, tool: lanes[tool]["ms"] / lanes["zparq"]["ms"]  # noqa: E731
    rows = [[case, number(lanes["zparq"]["ms"]), *[f"{ratio(lanes, tool):.1f}x" if tool in lanes else "-" for tool in others]] for case, lanes in found.items()]
    if len(rows) > 2:
        rows.append(["mean", "-", *[f"{mean(ratio(lanes, tool) for lanes in found.values()):.1f}x" if all(tool in lanes for lanes in found.values()) else "-" for tool in others]])
    return table(["Input", "zparq (ms)", *[TOOLS[tool].title for tool in others]], rows)


def amounts(suite, key, scale=1.0):
    """One figure of every tool, as it was measured."""
    found = cases(suite)
    tools = tools_of(found)
    return table(["Input", *[TOOLS[tool].title for tool in tools]], [[case, *[number(lanes[tool][key] * scale) if tool in lanes else "-" for tool in tools]] for case, lanes in found.items()])


def fastest():
    """zparq's share of the time and the peak of the fastest other reader of each file."""
    rows = []
    for case, lanes in cases("read").items():
        ours, tool = lanes["zparq"], min((tool for tool in lanes if tool != "zparq"), key=lambda tool: lanes[tool]["ms"])
        rows.append([case, TOOLS[tool].title, f"{ours['ms'] / lanes[tool]['ms']:.2f}", f"{ours['peak_mib'] / lanes[tool]['peak_mib']:.2f}"])
    return table(["File", "Fastest other reader", "Time", "Peak"], rows)


def headline():
    """Whole files in one paragraph: zparq's memory, the fastest other reader of each file, and the leanest over all."""
    found = list(cases("read").values())
    peaks = [lanes["zparq"]["peak_mib"] for lanes in found]
    ahead = [min(lane["ms"] for tool, lane in lanes.items() if tool != "zparq") / lanes["zparq"]["ms"] for lanes in found]
    everywhere = [tool for tool in found[0] if tool != "zparq" and all(tool in lanes for lanes in found)]
    ratios = {tool: [lanes[tool]["peak_mib"] / lanes["zparq"]["peak_mib"] for lanes in found] for tool in everywhere}
    tool = min(ratios, key=lambda tool: mean(ratios[tool]))
    return (
        f"zparq reads each of the {len(found)} files in {min(peaks):.0f} to {max(peaks):.0f} MiB of memory. The fastest other reader takes "
        f"{min(ahead):.1f} to {max(ahead):.1f} times as long, and {TOOLS[tool].title}, which needs the least memory of the others, "
        f"{min(ratios[tool]):.1f} to {max(ratios[tool]):.1f} times as much."
    )


def codecs():
    """Each codec against none: the mean over the tables of the size, the write, and the read."""
    found = cases("codecs")
    inputs = sorted({name.rpartition("-")[0] for name in found})
    rows = []
    for lane, title in CODECS.items():
        share = lambda job, key: mean(found[f"{name}-{job}"][lane][key] / found[f"{name}-{job}"]["uncompressed"][key] for name in inputs)  # noqa: E731
        rows.append([title, f"{share('write', 'bytes'):.2f}", f"{share('write', 'ms'):.1f}", f"{share('read', 'ms'):.1f}"])
    return table(["Codec", "Size", "Time to write", "Time to read"], rows)


def inputs(suite):
    return "\n".join(f"- **{name}**: {case['input']}." for name, case in results(suite)["cases"].items())


def machine():
    """What was measured, and on what, over all suites."""
    found = [results(suite) for suite in SUITES]
    about, commits = found[0]["machine"], sorted({case["zparq"] for suite in found for case in suite["cases"].values()})
    versions = ", ".join(f"{TOOLS[name].title} {version}" for name, version in about["tools"].items())
    return f"Measured on one core of an {about['processor']}: zparq at {' and '.join(commits)}, built by Zig {about['zig']}, {versions}."


TABLES = {
    "fastest": fastest,
    "headline": headline,
    "codecs": codecs,
    **{f"{suite} times": lambda suite=suite: times(suite) for suite in ("read", "columns", "rows", "write")},
    **{f"{suite} memory": lambda suite=suite: amounts(suite, "peak_mib") for suite in ("read", "columns", "rows", "growth")},
    "write memory": lambda: amounts("write", "added_mib"),
    "write sizes": lambda: amounts("write", "bytes", 1e-6),
    **{f"{suite} inputs": lambda suite=suite: inputs(suite) for suite in ("read", "columns", "rows", "write")},
    "machine": machine,
}


def filled(text):
    """The page with each place filled: a table between blank lines, or a sentence in its line."""
    def fill(match):
        start, name, gap, end = match[1], match[2], match[3], match[4]
        return f"{start}\n\n{TABLES[name]()}\n\n{end}" if gap == "\n" else f"{start} {TABLES[name]()} {end}"
    return re.sub(r"(<!-- bench: ([\w ]+) -->)([ \n]).*?(<!-- bench end -->)", fill, text, flags=re.S)


def main():
    stale = []
    for name in PAGES:
        path = ROOT / name
        if not path.exists():
            continue
        text = path.read_text()
        new = filled(text)
        if new != text:
            stale.append(name)
            if "--check" not in sys.argv:
                path.write_text(new)
    print(f"{'not as the results are' if '--check' in sys.argv else 'written'}: {', '.join(stale) or 'none'}")
    return 1 if stale and "--check" in sys.argv else 0


if __name__ == "__main__":
    sys.exit(main())
