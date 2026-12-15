"""The figures of the benchmark pages, light and dark, from bench/results/.

    python3 -B bench/figures.py

A figure has rows under headings. In each panel a row shows the mean over its inputs as a dot with
its number, on a bar from the least of them to the most, against a dashed line at 1x. The program
writes SVG, and ImageMagick (`magick` on the path) makes it a PNG with librsvg, in the JetBrains
Mono of assets/fonts/, whatever fonts the machine has. The PNGs go to wiki/assets/, which README.md
and bench/README.md show too.
"""

from math import exp, floor, log, log10
import os
from pathlib import Path
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parent))
from report import CODECS, cases, mean, tools_of  # noqa: E402
from suites import ROOT, TOOLS  # noqa: E402

THEMES = {
    "light": {"page": "#f5f2ea", "ink": "#151515", "label": "#5a554c", "grid": "#e5e2da", "rule": "#898884", "zparq": "#b66c11", "other": "#005486"},
    "dark": {"page": "#151515", "ink": "#f4eed7", "label": "#b8b09b", "grid": "#252420", "rule": "#6c6a61", "zparq": "#f7a41d", "other": "#738ac5"},
}
WIDTH, PAD = 760, 14
TEXT, LETTER = 15, 9  # the size of every text, and the width of each of its letters
HEAD, ROW = 40, 26  # the heights of a heading and of a row
ROOM = 58  # beside a panel, for the number of a bar that ends at its edge


class Page:
    def __init__(self, theme):
        self.theme, self.items = theme, []

    def text(self, x, y, words, color="label", anchor="start", weight=400):
        """Words centered on the height Y, with a rim in the color of the page where they cross a line."""
        t = self.theme
        words = words.replace("&", "&amp;").replace("<", "&lt;")
        self.items.append(f'<text x="{x:.1f}" y="{y + 5:.1f}" fill="{t[color]}" text-anchor="{anchor}" font-weight="{weight}" '
                          f'stroke="{t["page"]}" stroke-width="3" stroke-linejoin="round" paint-order="stroke">{words}</text>')

    def line(self, x0, y0, x1, y1, color, width=1.0, dash="none", opacity=1.0):
        self.items.append(f'<path d="M{x0:.1f} {y0:.1f}L{x1:.1f} {y1:.1f}" stroke="{self.theme[color]}" stroke-width="{width}" stroke-dasharray="{dash}" stroke-opacity="{opacity}"/>')

    def dot(self, x, y, color):
        self.items.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="4.5" fill="{self.theme[color]}" stroke="{self.theme["page"]}" stroke-width="2" paint-order="stroke"/>')

    def svg(self, height):
        return (f'<svg xmlns="http://www.w3.org/2000/svg" width="{WIDTH}" height="{height:.0f}" font-family="JetBrains Mono" font-size="{TEXT}">'
                f'<rect width="{WIDTH}" height="{height:.0f}" fill="{self.theme["page"]}"/><g transform="translate({PAD} {PAD})">{"".join(self.items)}</g></svg>')


def multiple(value):
    return f"{value:.2f}x" if value < 1 else f"{value:.1f}x" if value < 9.95 else f"{value:.0f}x"


def ticks(low, high, place):
    """The powers of ten in a range, and twice and five times each, as far as their numbers have room."""
    found = []
    for value in (m * 10.0**k for m in (1, 2, 5) for k in range(floor(log10(low)), 4)):
        if low <= value <= high and all(abs(place(value) - place(other)) >= 44 for other in found):
            found.append(value)
    return sorted(found)


def rows(theme, groups, panels, one, legend):
    """GROUPS are (heading, [(name, color, [the values of each panel])]), PANELS (heading, caption), and
    ONE is the color of the line at 1x."""
    page = Page(theme)
    names = 14 + LETTER * max(len(name) for _, lines in groups for name, _, _ in lines)
    each = (WIDTH - 2 * PAD - names) / len(panels)
    bottom = 24 + sum(HEAD * bool(heading) + ROW * len(lines) for heading, lines in groups)
    places = []
    for i, (heading, caption) in enumerate(panels):
        values = [value for _, lines in groups for _, _, found in lines for value in found[i]] + [1.0]
        low, high = min(values), max(values)
        edge = (high / low) ** 0.05
        low, high, x0, x1 = low / edge, high * edge, names + i * each, names + (i + 1) * each - ROOM
        place = lambda value, low=low, high=high, x0=x0, x1=x1: x0 + (x1 - x0) * log(value / low) / log(high / low)  # noqa: E731
        places.append(place)
        page.text(x0, 6, heading, "ink", weight=500)
        for value in ticks(low, high, place):
            page.line(place(value), 24, place(value), bottom, "grid")
            page.text(place(value), bottom + 16, f"{value:g}x", anchor="middle")
        page.line(x0, bottom, x1, bottom, "rule")
        page.text(x0, bottom + 40, caption)
    y = 24
    for heading, lines in groups:
        if heading:
            page.text(0, y + HEAD - 14, heading, "ink", weight=500)
            y += HEAD
        for place in places:
            page.line(place(1), y, place(1), y + ROW * len(lines), one, 2, "5 4")
        for name, color, found in lines:
            page.text(0, y + ROW / 2, name, "ink" if color == "zparq" else "label")
            for i, (place, values) in enumerate(zip(places, found)):
                middle, right = place(mean(values)), place(max(values))
                page.line(place(min(values)), y + ROW / 2, right, y + ROW / 2, color, 2, opacity=0.45)
                page.dot(middle, y + ROW / 2, color)
                # A panel that stays below 1x has its numbers past the line, out of its way.
                below = all(mean(line[2][i]) < 1 for line in lines)
                page.text(max(middle + 5, place(1) if below else right) + 9, y + ROW / 2, multiple(mean(values)))
            y += ROW
    x = 0
    for mark, color, words in legend:
        if mark == "dot":
            page.dot(x + 9, bottom + 72, color)
        else:
            page.line(x, bottom + 72, x + 18, bottom + 72, color, 2, "5 4" if mark == "dash" else "none", 1 if mark == "dash" else 0.45)
        page.text(x + 26, bottom + 72, words)
        x += 26 + LETTER * len(words) + 28
    return page.svg(bottom + 88 + 2 * PAD)


def jobs(theme):
    """Every other tool against zparq, for each job of the bench, the fastest first."""
    groups = []
    for suite, heading, memory in (("read", "Read a whole file", "peak_mib"), ("columns", "Read three columns", "peak_mib"),
                                   ("rows", "Read some rows", "peak_mib"), ("write", "Write a table", "added_mib")):
        found = cases(suite)
        against = {tool: [[lanes[tool][key] / lanes["zparq"][key] for lanes in found.values() if tool in lanes] for key in ("ms", memory)]
                   for tool in tools_of(found) if tool != "zparq"}
        groups.append((heading, [(TOOLS[tool].title, "other", against[tool]) for tool in sorted(against, key=lambda tool: mean(against[tool][0]))]))
    return rows(theme, groups, [("Time", "its time / zparq's"), ("Memory", "its memory / zparq's")], "zparq",
                [("dash", "zparq", "zparq (1x)"), ("dot", "other", "the mean over a job's inputs"), ("bar", "other", "their range")])


def codecs(theme):
    """Every codec against none, over the four tables of the bench, the smallest file last."""
    found = cases("codecs")
    tables = sorted({name.rpartition("-")[0] for name in found})
    share = lambda lane, job, key: [found[f"{name}-{job}"][lane][key] / found[f"{name}-{job}"]["uncompressed"][key] for name in tables]  # noqa: E731
    lines = [(title, "zparq" if lane == "zstd-3" else "other", [share(lane, "write", "bytes"), share(lane, "write", "ms"), share(lane, "read", "ms")])
             for lane, title in CODECS.items() if lane != "uncompressed"]
    lines.sort(key=lambda line: -mean(line[2][0]))
    return rows(theme, [("", lines)], [("Size", "file / no codec"), ("Write", "time / no codec"), ("Read", "time / no codec")], "rule",
                [("dash", "rule", "no codec (1x)"), ("dot", "zparq", "the default"), ("dot", "other", "the mean of four tables"), ("bar", "other", "range")])


def main():
    with tempfile.TemporaryDirectory() as folder:
        # The renderer finds the font of the repository, and those of the machine after it.
        config = Path(folder, "fonts.conf")
        config.write_text(f'<fontconfig><dir>{ROOT / "assets/fonts"}</dir><include ignore_missing="yes">/etc/fonts/fonts.conf</include></fontconfig>')
        for name, draw in (("bench-jobs", jobs), ("bench-codecs", codecs)):
            for mode, theme in THEMES.items():
                svg = Path(folder, f"{name}-{mode}.svg")
                svg.write_text(draw(theme))
                subprocess.run(["magick", "-density", "200", "-background", theme["page"], f"RSVG:{svg}", "-flatten", "-strip", "-dither", "None", "-colors", "256",
                                "-define", "png:compression-level=9", f"PNG8:{ROOT / 'wiki/assets' / svg.stem}.png"], env={**os.environ, "FONTCONFIG_FILE": str(config)}, check=True)


if __name__ == "__main__":
    main()
