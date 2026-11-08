"""The zparq logo files: icon, README logos, section strips and the social card.

The icon is a 160 x 160 near-black tile with an amber border. On it stand
three columns of a Parquet file, each a stack of page cells. The middle
column is the one being read: it is lifted out of the file, amber, under a
45-degree arrowhead, and the empty slot it leaves shows where it came from.
Below the columns is a foot with the Z of the Zig logo seated in it.

The name is set in outlined JetBrains Mono Bold; its z is amber, so the name
carries the family's Zig signal. On a light page the amber deepens to burnt amber,
which keeps 3:1 contrast on white.

The section strip is 480 x 28: columns of page cells either side of the Zig
Z, scattered at the ends and whole near the centre, with one amber column
each side.

Every shape is computed from the constants below, so rebuilding gives the
same files.

Usage:
  python brand.py --mono JETBRAINS_MONO --inter INTER [--address ADDR] OUTDIR

JETBRAINS_MONO and INTER are the variable fonts (TTF or WOFF2). Needs
fontTools, brotli for WOFF2 input, and uharfbuzz. To make the PNG that a
repository's social preview takes, render social-preview.svg at 1280 x 640.
"""

from __future__ import annotations

import argparse
import io
from pathlib import Path

NAME = "zparq"

# Colours: the near-black tile, cream, Zig amber, and the text greys on dark.
INK = "#151515"
CREAM = "#f4eed7"
AMBER = "#f7a41d"
BURNT = "#b66c11"  # amber on a light page
TAGLINE = "#b8b09b"
TRACE = "#8a8372"


def fmt(v: float) -> str:
    return f"{v:.2f}".rstrip("0").rstrip(".")


# ------------------------------------------------------------------ tile --

TILE = f'<rect x="3" y="3" width="154" height="154" rx="27" fill="{INK}" stroke="{AMBER}" stroke-width="3"/>'

# The Zig logomark's Z in its own 150 x 140 box (https://github.com/ziglang/logo, CC BY-SA 4.0).
Z_POLY = ('<polygon points="56,22 62,36 37,44"/><polygon points="56,22 111,22 111,44 37,44 56,32"/>'
          '<polygon points="116,95 97,117 90,104"/><polygon points="116,95 100,104 97,117 42,117 42,95"/>'
          '<polygon points="150,0 52,117 3,140 101,22"/>')


def zig(cx: float, cy: float, scale: float, fill: str) -> str:
    return (f'<g fill="{fill}" transform="translate({fmt(cx - 75 * scale)} {fmt(cy - 70 * scale)}) '
            f'scale({fmt(scale)})">{Z_POLY}</g>')


# The foot: two cream bars with the Z seated between them, cut at the lean of its diagonal.
FOOT = (
    f'<path d="M46.75 127.3H74.65L66.7 136.8H46.75A4.75 4.75 0 0 1 46.75 127.3Z" fill="{CREAM}"/>'
    f'<path d="M93.6 127.3H113.25A4.75 4.75 0 0 1 113.25 136.8H85.65Z" fill="{CREAM}"/>'
    + zig(80, 132.1, 0.1, AMBER)
)

# ------------------------------------------------------------------ mark --

FLOOR = 122.5  # the underside of the mark
CELL_W, CELL_H, CELL_R = 22, 12, 2
ROW_GAP, COL_GAP = 4, 10
ROWS, COLS, READ = 4, 3, 1  # READ is the column being read
PITCH = CELL_H + ROW_GAP
HEAD_W = 40  # the arrowhead's base; its sides run at 45 degrees
HEAD_GAP = ROW_GAP


def cell(x: float, y: float, w: float, h: float, r: float, fill: str) -> str:
    return f'<rect x="{fmt(x)}" y="{fmt(y)}" width="{fmt(w)}" height="{fmt(h)}" rx="{fmt(r)}" fill="{fill}"/>'


def mark() -> str:
    x0 = 80 - (COLS * CELL_W + (COLS - 1) * COL_GAP) / 2
    top = FLOOR - ROWS * PITCH + ROW_GAP
    out = []
    for c in range(COLS):
        x = x0 + c * (CELL_W + COL_GAP)
        lift = PITCH if c == READ else 0
        fill = AMBER if c == READ else CREAM
        for r in range(ROWS):
            out.append(cell(x, top - lift + r * PITCH, CELL_W, CELL_H, CELL_R, fill))
        if c == READ:
            cx, base, h = x + CELL_W / 2, top - lift - HEAD_GAP, HEAD_W / 2
            out.append(f'<path d="M{fmt(cx)} {fmt(base - h)}L{fmt(cx + h)} {fmt(base)}H{fmt(cx - h)}Z" '
                       f'fill="{fill}"/>')
    return "".join(out)


ICON_DESC = ("Three columns of a Parquet file on a dark tile, each a stack of page cells. The middle column is "
             "amber and lifted out of the file under an arrowhead, leaving an empty slot below it. The columns "
             "stand on a foot with the amber Z of the Zig logo seated in it.")

# ------------------------------------------------------------------ type --


class Face:
    """One weight of a variable font, shaped with HarfBuzz and drawn as SVG path data."""

    def __init__(self, path: str, wght: float):
        from fontTools.ttLib import TTFont
        from fontTools.varLib.instancer import instantiateVariableFont

        font = instantiateVariableFont(TTFont(path), {"wght": wght})
        font.flavor = None
        buf = io.BytesIO()
        font.save(buf)
        self.data = buf.getvalue()
        self.upem = font["head"].unitsPerEm
        self.cap = font["OS/2"].sCapHeight
        self.glyphs = font.getGlyphSet()
        self.order = font.getGlyphOrder()

    def shape(self, text: str):
        import uharfbuzz as hb

        buf = hb.Buffer()
        buf.add_str(text)
        buf.guess_segment_properties()
        hb.shape(hb.Font(hb.Face(self.data)), buf, {"kern": True, "liga": False, "calt": False})
        return [(self.order[i.codepoint], p.x_advance, p.x_offset) for i, p in zip(buf.glyph_infos, buf.glyph_positions)]

    def ink(self, text: str, track: float = 0.0):
        """Per glyph: (pen recording, x offset in font units); and the ink's left and right edges."""
        from fontTools.pens.boundsPen import BoundsPen
        from fontTools.pens.recordingPen import DecomposingRecordingPen

        items, x, lo, hi = [], 0.0, float("inf"), float("-inf")
        for name, adv, xo in self.shape(text):
            pen = DecomposingRecordingPen(self.glyphs)
            self.glyphs[name].draw(pen)
            bounds = BoundsPen(None)
            pen.replay(bounds)
            if bounds.bounds:
                lo, hi = min(lo, bounds.bounds[0] + x + xo), max(hi, bounds.bounds[2] + x + xo)
            items.append((pen, x + xo))
            x += adv + track * self.upem
        return items, lo, hi

    def set(self, text: str, size: float, x: float, base: float, fills, align: str = "left",
            track: float = 0.0) -> tuple[str, float]:
        """Outline `text` at font size `size`. `fills` is one colour, or one per character.
        Alignment uses the ink's edges. Returns the SVG and the ink width."""
        from fontTools.pens.svgPathPen import SVGPathPen
        from fontTools.pens.transformPen import TransformPen

        items, lo, hi = self.ink(text, track)
        s = size / self.upem
        width = (hi - lo) * s
        left = {"left": x, "center": x - width / 2}[align]
        fills = [fills] * len(items) if isinstance(fills, str) else fills
        paths: dict[str, SVGPathPen] = {}
        for (pen, ox), fill in zip(items, fills):
            out = paths.setdefault(fill, SVGPathPen(None, ntos=fmt))
            pen.replay(TransformPen(out, (s, 0, 0, -s, left - lo * s + ox * s, base)))
        svg = "".join(f'<path d="{p.getCommands()}" fill="{fill}"/>' for fill, p in paths.items() if p.getCommands())
        return svg, width

    def width(self, text: str, size: float, track: float = 0.0) -> float:
        _, lo, hi = self.ink(text, track)
        return (hi - lo) * size / self.upem


def name(mono: Face, cx: float, base: float, cap: float, ink: str, signal: str) -> str:
    """'zparq' with cap height `cap`, centred on cx; the z in the signal colour."""
    return mono.set(NAME, cap * mono.upem / mono.cap, cx, base, [signal] + [ink] * (len(NAME) - 1), align="center")[0]


# ----------------------------------------------------------------- strip --

STRIP_W, STRIP_H = 480, 28
STRIP_CELL_H, STRIP_GAP, STRIP_COL_GAP = 3.5, 1.5, 4
STRIP_CLEAR = 22  # from the centre to the first column
# Columns from the centre outward: width, and which of the four cells are present (top to bottom).
STRIP_COLS = [
    (6, "1111"), (6, "1111"), (7, "1111"), (7, "1111"), (8, "1111"), (8, "1101"),
    (9, "1011"), (9, "0110"), (10, "1001"), (10, "0100"), (11, "0010"), (11, "1000"),
]
STRIP_LIT = 3  # the amber column each side, counted from the centre


def strip_body(ink: str, signal: str) -> str:
    top = (STRIP_H - (4 * STRIP_CELL_H + 3 * STRIP_GAP)) / 2
    quiet, lit = [], []
    for side in (-1, 1):
        reach = STRIP_CLEAR
        for k, (w, cells) in enumerate(STRIP_COLS):
            x = STRIP_W / 2 + reach if side > 0 else STRIP_W / 2 - reach - w
            for r, present in enumerate(cells):
                if present == "1":
                    y = top + r * (STRIP_CELL_H + STRIP_GAP)
                    (lit if k == STRIP_LIT else quiet).append(
                        f'<rect x="{fmt(x)}" y="{fmt(y)}" width="{w}" height="{STRIP_CELL_H}" rx="0.8"/>')
            reach += w + STRIP_COL_GAP
    return (f'<defs><linearGradient id="fade" x1="0" y1="0" x2="{STRIP_W}" y2="0" gradientUnits="userSpaceOnUse">'
            '<stop offset="0" stop-color="#fff" stop-opacity="0"/><stop offset=".3" stop-color="#fff"/>'
            '<stop offset=".7" stop-color="#fff"/><stop offset="1" stop-color="#fff" stop-opacity="0"/>'
            f'</linearGradient><mask id="ends"><rect width="{STRIP_W}" height="{STRIP_H}" fill="url(#fade)"/></mask></defs>'
            f'<g mask="url(#ends)"><g fill="{ink}">{"".join(quiet)}</g><g fill="{signal}">{"".join(lit)}</g></g>'
            + zig(STRIP_W / 2, STRIP_H / 2, 0.17, signal))


STRIP_DESC = ("Columns of page cells either side of the Z of the Zig logo, scattered at the ends and whole near "
              "the centre; the same column each side is amber.")

# ------------------------------------------------------------------ card --

CARD_W, CARD_H, CARD_M = 1280, 640, 64
CARD_LABEL = "ZIG LIBRARY FOR COLUMNAR DATA"
CARD_SENTENCE = "Native Zig reader and writer for Apache Parquet, with Arrow C Data and IPC."
CARD_FACTS = ["Parquet I/O", "Arrow C Data", "Arrow IPC"]


def wrap(face: Face, text: str, size: float, width: float) -> list[str]:
    lines, cur = [], ""
    for word in text.split():
        trial = f"{cur} {word}".strip()
        if cur and face.width(trial, size) > width:
            lines.append(cur)
            cur = word
        else:
            cur = trial
    return lines + [cur]


def card(mono: Face, mono_r: Face, inter: Face, inter_label: Face, address: str | None) -> str:
    s = 2.4  # the icon, raised so the strip has room below it
    ix, iy = CARD_M + 8, (CARD_H - 160 * s) / 2 - 32
    icon = f'<g transform="translate({fmt(ix)} {fmt(iy)}) scale({s})">{TILE}{mark()}{FOOT}</g>'
    x0, right = ix + 160 * s + 72, CARD_W - CARD_M
    tw = right - x0
    rec, y = [], 0.0
    rec.append(inter_label.set(CARD_LABEL, 20, x0, y + 15, TAGLINE, track=0.18)[0])
    size = min(108, tw / (len(NAME) * 0.6))
    cap = size * mono.cap / mono.upem
    y += 15 + 26 + cap
    rec.append(mono.set(NAME, size, x0, y, [AMBER] + [CREAM] * (len(NAME) - 1))[0])
    lines = wrap(inter, CARD_SENTENCE, 30, tw)
    if len(lines) > 2:
        raise SystemExit(f"the card sentence takes {len(lines)} lines; it must fit in two")
    y += 22 + 0.25 * cap  # room for the p and q below the baseline
    for line in lines:
        y += 40
        rec.append(inter.set(line, 30, x0, y, CREAM)[0])
    y += 30
    fx, fh, fs, pad = x0, 46, 21, 18
    for fact in CARD_FACTS:
        fw = mono_r.width(fact, fs) + 2 * pad
        rec.append(f'<rect x="{fmt(fx)}" y="{fmt(y)}" width="{fmt(fw)}" height="{fh}" rx="6" fill="none" '
                   f'stroke="{CREAM}" stroke-width="2.2"/>')
        base = y + fh / 2 + fs * mono_r.cap / mono_r.upem / 2
        rec.append(mono_r.set(fact, fs, fx + pad, base, CREAM)[0])
        fx += fw + 14
    y += fh
    if address:
        y += 42
        rec.append(mono_r.set(address, 22, x0, y, TRACE)[0])
    height = y + 6
    dy = iy + 80 * s - height / 2
    rule = (f'<path d="M{fmt(x0 - 36)} {fmt(dy - 4)}V{fmt(dy + height)}" stroke="{TRACE}" stroke-width="2" '
            'stroke-linecap="round"/>')
    record = f'<g transform="translate(0 {fmt(dy)})">{"".join(rec)}</g>'
    strip = (f'<g transform="translate({fmt((CARD_W - 2 * STRIP_W) / 2)} {fmt(CARD_H - CARD_M - 2 * STRIP_H)}) '
             f'scale(2)">{strip_body(CREAM, AMBER)}</g>')
    desc = (f"The zparq icon beside the name zparq, the sentence: {CARD_SENTENCE} The facts "
            f"{', '.join(CARD_FACTS)}, and the zparq section strip along the foot.")
    return svg_doc(CARD_W, CARD_H, f'<rect width="{CARD_W}" height="{CARD_H}" fill="{INK}"/>'
                   + icon + rule + record + strip, desc)


# ----------------------------------------------------------------- files --


def svg_doc(w: int, h: int, body: str, desc: str) -> str:
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" '
            f'aria-labelledby="title description">\n  <title id="title">zparq</title>\n'
            f'  <desc id="description">{desc}</desc>\n  {body}\n</svg>\n')


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--mono", required=True, help="JetBrains Mono variable font")
    ap.add_argument("--inter", required=True, help="Inter variable font")
    ap.add_argument("--address", help="repository address for the social card")
    ap.add_argument("outdir", type=Path)
    a = ap.parse_args()
    mono, mono_r = Face(a.mono, 700), Face(a.mono, 400)
    inter, inter_label = Face(a.inter, 400), Face(a.inter, 600)
    body = TILE + mark() + FOOT
    named = " Below it the name zparq, its z in amber."
    files = {
        "zparq-icon.svg": svg_doc(160, 160, body, ICON_DESC),
        "logo-readme-dark.svg": svg_doc(160, 200, body + name(mono, 80, 192, 26, CREAM, AMBER), ICON_DESC + named),
        "logo-readme-light.svg": svg_doc(160, 200, body + name(mono, 80, 192, 26, INK, BURNT), ICON_DESC + named),
        "footer-dark.svg": svg_doc(STRIP_W, STRIP_H, strip_body(CREAM, AMBER), STRIP_DESC),
        "footer-light.svg": svg_doc(STRIP_W, STRIP_H, strip_body(INK, BURNT), STRIP_DESC),
        "social-preview.svg": card(mono, mono_r, inter, inter_label, a.address),
    }
    a.outdir.mkdir(parents=True, exist_ok=True)
    for fname, text in files.items():
        (a.outdir / fname).write_text(text)
        print(a.outdir / fname, f"{len(text.encode()) / 1024:.1f} KB")


if __name__ == "__main__":
    main()
