"""The wiki's figures, light and dark, drawn from the bytes of the bundled test files.

    python3 -I -B wiki/assets/figures.py KIT_DIR SVG_DIR

KIT_DIR holds figkit.py and firefox.py, the drawing kit: SVG from the Python standard library,
rasterized to PNG in headless Firefox, offline. The PNGs go to this directory, the SVGs to SVG_DIR,
which stays out of the repository.

Every number drawn here was read from a file in tests/data:

- pruning.parquet (written by PyArrow 25.0.1, tools/fixtures.py pruning_table): 76,862 bytes, three
  row groups of 1000 rows, four columns, uncompressed v1 pages. The chunk offsets and sizes come
  from its footer; the page sizes and first rows from the page headers of each chunk. The id
  column holds the row number, so a page's ids are its rows.
- nested_strings.parquet: the four rows of `items` and the levels zparq reads from them.
"""

import sys
from pathlib import Path

if len(sys.argv) != 3:
    sys.exit(__doc__)
sys.path.insert(0, sys.argv[1])
from figkit import Figure, build  # noqa: E402

HERE = Path(__file__).resolve().parent

FILE_BYTES = 76_862
# Row groups: (first byte, chunk ends of id, key, name, tags).
GROUPS = [
    (4, [8112, 11864, 19862, 24080]),
    (24080, [32188, 35580, 44688, 48906]),
    (48906, [57014, 60773, 69881, 74135]),
]
PAGE_INDEX = (74_135, 75_444)
FOOTER = (75_444, 76_854)
# Pages of the id chunk in row group 0: (first byte, bytes, rows).
ID_PAGES = [(4, 2075, 256), (2079, 2075, 256), (4154, 2075, 256), (6229, 1883, 232)]
# First row of each page, per row group, for three flat columns.
PAGE_STARTS = {
    "id": [[0, 256, 512, 768]] * 3,
    "key": [[0, 576], [0, 704], [0, 576]],
    "name": [[0, 320, 576, 832], [0, 256, 512, 768], [0, 256, 512, 768]],
}
GROUP_ROWS = 1000


def kib(n):
    return f"{n / 1024:.1f} KiB"


def file_layout(t):
    """pruning.parquet at byte scale, with the id chunk of row group 0 opened into its pages."""
    f = Figure(t, width=740, height=300, xlim=(-2500, FILE_BYTES + 2500), ylim=(0, 10))
    names = ["id", "key", "name", "tags"]
    y = 7.2
    for g, (start, ends) in enumerate(GROUPS):
        lo = start
        for c, end in enumerate(ends):
            fill = t["accent"] if (g, c) == (0, 0) else t["cell"]
            f.box(lo, end, y - 0.7, y + 0.7, fill, stroke=t["bg"], width=1.2)
            if g == 0:
                f.text((lo + end) / 2, y, names[c], f.ink_on(fill), 11, "middle", "middle", mono=True)
            lo = end
        f.text((start + ends[-1]) / 2, y + 1.2, f"row group {g}", t["ink"], 12, "middle", "bottom")
        f.text((start + ends[-1]) / 2, y + 2.25, f"rows {g * GROUP_ROWS}-{g * GROUP_ROWS + GROUP_ROWS - 1}",
               t["ink2"], 11, "middle", "bottom")
    f.box(*PAGE_INDEX, y - 0.7, y + 0.7, t["violet"], stroke=t["bg"], width=1.2)
    f.box(*FOOTER, y - 0.7, y + 0.7, t["violet"], stroke=t["bg"], width=1.2)
    for x, label in ((0, "PAR1"), (FILE_BYTES, "PAR1")):
        f.line(x, y - 0.95, x, y + 0.95, t["ink"], 2)
        f.text(x, y - 1.35, label, t["ink2"], 11, "middle", "top", mono=True)
    f.text(PAGE_INDEX[0] - 1500, y - 1.35, "page index", t["ink2"], 11, "end", "top")
    f.line(PAGE_INDEX[0] - 1300, y - 1.55, (PAGE_INDEX[0] + PAGE_INDEX[1]) / 2, y - 0.75, t["ink2"], 1)
    f.text(FOOTER[1] + 600, y + 2.25, "footer", t["ink2"], 11, "end", "bottom")
    f.line(FOOTER[1] + 300, y + 1.7, (FOOTER[0] + FOOTER[1]) / 2, y + 0.75, t["ink2"], 1)
    # the id chunk of group 0, opened into its pages
    z0, z1, zy = 3000, 60000, 2.6
    scale = (z1 - z0) / (ID_PAGES[-1][0] + ID_PAGES[-1][1] - ID_PAGES[0][0])
    f.line(4, y - 0.7, z0, zy + 0.75, t["muted"], 1, "3 3")
    f.line(8112, y - 0.7, z1, zy + 0.75, t["muted"], 1, "3 3")
    for i, (at, size, rows) in enumerate(ID_PAGES):
        a = z0 + (at - 4) * scale
        b = a + size * scale
        f.box(a, b, zy - 0.7, zy + 0.7, t["accent"], stroke=t["bg"], width=1.5)
        first = sum(p[2] for p in ID_PAGES[:i])
        f.text((a + b) / 2, zy + 0.1, f"page {i}", f.ink_on(t["accent"]), 11, "middle", "bottom")
        f.text((a + b) / 2, zy - 0.15, f"rows {first}-{first + rows - 1}", f.ink_on(t["accent"]), 11, "middle", "top",
               mono=True)
        f.text((a + b) / 2, zy - 1.1, f"{size} bytes", t["ink2"], 11, "middle", "top")
    f.text(z1 + 1200, zy, "the id column chunk of\nrow group 0: a header\nand values per page", t["ink2"], 11,
           "start", "middle")
    return f


# nested_strings.parquet, column items: the rows and the level entries zparq reads.
ROWS = ["null", "[]", "[null]", '["a", null, "bb"]']
ENTRIES = [(0, "", 0, 0), (1, "", 1, 0), (2, "null", 2, 0), (3, '"a"', 3, 0), (3, "null", 2, 1), (3, '"bb"', 3, 1)]


def levels(t):
    """Four list rows become six level entries; the levels say where each entry stops."""
    f = Figure(t, width=740, height=250, xlim=(-2.2, 6.2), ylim=(0, 10))
    w = 0.86
    for i, (row, value, d, r) in enumerate(ENTRIES):
        present = d == 3
        fill = t["accent"] if present else t["cell"]
        f.box(i, i + w, 5.0, 6.6, fill, stroke=t["bg"], width=1.5)
        label = value or ("null list" if d == 0 else "empty list")
        f.text(i + w / 2, 5.8, label, f.ink_on(fill), 12, "middle", "middle", mono=bool(value))
        f.text(i + w / 2, 3.7, str(d), t["ink"], 14, "middle", "middle", mono=True)
        f.text(i + w / 2, 2.4, str(r), t["ink"], 14, "middle", "middle", mono=True)
    f.text(-0.15, 3.7, "definition", t["ink2"], 12, "end", "middle")
    f.text(-0.15, 2.4, "repetition", t["ink2"], 12, "end", "middle")
    f.text(-0.15, 5.8, "entry", t["ink2"], 12, "end", "middle")
    # rows over their entries
    spans = [(0, 1), (1, 2), (2, 3), (3, 6)]
    for k, (a, b) in enumerate(spans):
        x0, x1 = a + 0.04, b - 1 + w - 0.04
        f.line(x0, 7.15, x1, 7.15, t["ink2"], 1.3)
        f.line(x0, 7.0, x0, 7.3, t["ink2"], 1.3)
        f.line(x1, 7.0, x1, 7.3, t["ink2"], 1.3)
        f.text((x0 + x1) / 2, 7.7, f"row {k}", t["ink2"], 11, "middle", "bottom")
        f.text((x0 + x1) / 2, 8.75, ROWS[k], t["ink"], 12, "middle", "bottom", mono=True)
    f.text(-0.15, 8.4, "row", t["ink2"], 12, "end", "middle")
    f.text(0, 0.9, "definition 3: a string is present   |   repetition 1: the entry continues the row's list",
           t["ink2"], 11, "start", "middle")
    return f


def batches_and_pages(t):
    """Batches of 400 rows cut at row groups, never at pages."""
    f = Figure(t, width=740, height=250, xlim=(-420, 3040), ylim=(0, 10))
    lanes = [("id pages", 7.6), ("key pages", 6.3), ("name pages", 5.0)]
    for name, y in lanes:
        f.text(-40, y, name, t["ink2"], 12, "end", "middle")
        for g in range(3):
            starts = PAGE_STARTS[name.split()[0]][g] + [GROUP_ROWS]
            for a, b in zip(starts, starts[1:]):
                f.box(g * GROUP_ROWS + a, g * GROUP_ROWS + b, y - 0.45, y + 0.45, t["cell"], stroke=t["bg"], width=1.5)
    yb = 3.1
    f.text(-40, yb, "batches", t["ink"], 12, "end", "middle")
    for g in range(3):
        for a, b in ((0, 400), (400, 800), (800, 1000)):
            x0, x1 = g * GROUP_ROWS + a, g * GROUP_ROWS + b
            f.box(x0, x1, yb - 0.6, yb + 0.6, t["accent"], stroke=t["bg"], width=1.5)
            f.text((x0 + x1) / 2, yb, str(b - a), f.ink_on(t["accent"]), 11, "middle", "middle", mono=True)
    for g in range(4):
        x = g * GROUP_ROWS
        f.vline(x, 1.9, 8.6, t["ink2"], 1.2, "4 3")
    for g in range(3):
        f.text(g * GROUP_ROWS + GROUP_ROWS / 2, 9.2, f"row group {g}", t["ink"], 12, "middle", "middle")
    f.axis(0, 3000, 1.1, ticks=range(0, 3001, 500))
    return f


# The rows of the recipe `rows tests/data/pruning.parquet 997 1003`.
FIRST, END = 997, 1003


def row_range(t):
    """Six rows on both sides of a row group boundary, and the pages of each column that hold them."""
    f = Figure(t, width=740, height=230, xlim=(-420, 3040), ylim=(0, 10))
    for name, y in (("id pages", 7.0), ("key pages", 5.4), ("name pages", 3.8)):
        f.text(-40, y, name, t["ink2"], 12, "end", "middle")
        for g in range(3):
            starts = PAGE_STARTS[name.split()[0]][g] + [GROUP_ROWS]
            for a, b in zip(starts, starts[1:]):
                lo, hi = g * GROUP_ROWS + a, g * GROUP_ROWS + b
                read = lo < END and hi > FIRST
                fill = t["accent"] if read else t["cell"]
                f.box(lo, hi, y - 0.55, y + 0.55, fill, stroke=t["bg"], width=1.5)
                if read:
                    f.text((lo + hi) / 2, y, f"{hi - lo}", f.ink_on(fill), 11, "middle", "middle", mono=True)
    for g in range(4):
        f.vline(g * GROUP_ROWS, 2.6, 8.1, t["ink2"], 1.2, "4 3")
    for g in range(3):
        f.text(g * GROUP_ROWS + GROUP_ROWS / 2, 9.1, f"row group {g}", t["ink"], 12, "middle", "middle")
    f.vline((FIRST + END) / 2, 2.2, 8.4, t["ink"], 2.2)
    f.text(1060, 2.2, "rows 997 to 1002", t["ink"], 12, "start", "middle")
    f.axis(0, 3000, 1.3, ticks=range(0, 3001, 500))
    return f


# The filter `id between 2500 and 2600` against the statistics and the ColumnIndex.
LO, HI = 2500, 2600


def pruning(t):
    """Row groups 0 and 1 are skipped by their statistics; in group 2, two pages by the page index."""
    f = Figure(t, width=740, height=300, xlim=(-470, 3040), ylim=(0, 12.4))
    # top: the row groups and their statistics
    yg = 10.0
    f.text(-40, yg, "row groups", t["ink2"], 12, "end", "middle")
    for g in range(3):
        x0, x1 = g * GROUP_ROWS, (g + 1) * GROUP_ROWS
        skipped = x1 <= LO
        f.rect(x0, x1, yg, 1.2, t["panel"] if skipped else t["cell"], stroke=t["muted"] if skipped else t["bg"],
               width=1.2, hatch=skipped)
        f.text((x0 + x1) / 2, yg, f"min {x0}  max {x1 - 1}", t["ink"], 11, "middle", "middle", mono=True, halo=skipped)
    f.box(LO, HI + 1, yg + 0.72, yg + 1.02, t["accent"])
    f.text(1000, 11.35, "skipped: their statistics exclude the range", t["ink2"], 11, "middle", "middle")
    f.text(2550, 11.5, "id between 2500 and 2600", t["accent_text"], 11, "middle", "middle", mono=True)
    # bottom: row group 2's id pages, three times the scale
    zoom = lambda id_: (id_ - 2 * GROUP_ROWS) * 3  # noqa: E731
    yp = 5.6
    f.line(2000, yg - 0.62, zoom(2000), yp + 0.9, t["muted"], 1, "3 3")
    f.line(3000, yg - 0.62, zoom(3000), yp + 0.9, t["muted"], 1, "3 3")
    f.text(-40, yp, "row group 2,\nid pages", t["ink2"], 12, "end", "middle")
    f.band(zoom(LO), zoom(HI + 1), t["region"], yp - 0.9, yp + 1.1)
    starts = PAGE_STARTS["id"][2] + [GROUP_ROWS]
    for a, b in zip(starts, starts[1:]):
        lo, hi = 2 * GROUP_ROWS + a, 2 * GROUP_ROWS + b - 1
        read = lo <= HI and hi >= LO
        fill = t["accent"] if read else t["cell"]
        f.rect(zoom(lo), zoom(hi + 1), yp, 1.3, fill, stroke=t["bg"], width=1.5)
        f.text((zoom(lo) + zoom(hi + 1)) / 2, yp, f"min {lo}  max {hi}", f.ink_on(fill), 11, "middle", "middle", mono=True)
    f.span(zoom(2256), zoom(2768), 3.3, "returned: ids 2256-2767, 512 rows, 101 of them in the range")
    f.axis(0, 3000, 1.3, ticks=range(0, 3001, 750), labels=[str(v) for v in range(2000, 3001, 250)])
    return f


FIGURES = [
    ("file-layout", file_layout),
    ("levels", levels),
    ("batches-and-pages", batches_and_pages),
    ("row-range", row_range),
    ("pruning", pruning),
]

if __name__ == "__main__":
    build(FIGURES, png_dir=str(HERE), svg_dir=sys.argv[2])
