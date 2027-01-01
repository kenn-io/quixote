"""Draw benchmark charts from the summary that publish_benchmarks.py checks.

Each function returns one SVG. An engine keeps its color in every chart, and an earlier
release of Quixote or a development build of another engine has a paler one. The tables next to the charts on our pages hold every value.
"""
from __future__ import annotations

import html
import math
import re
import textwrap

FONT = "-apple-system, BlinkMacSystemFont, 'Inter', 'Segoe UI', Roboto, Helvetica, Arial, sans-serif"
WIDTH = 760
INK = {"light": {"card": "#fafafa", "line": "#e4e4e7", "text": "#09090b", "muted": "#52525b", "subtle": "#71717a"},
       "dark": {"card": "#111114", "line": "#27272a", "text": "#fafafa", "muted": "#d4d4d8", "subtle": "#a1a1aa"}}
# In this order, neighbors stay apart for color-blind readers, in both modes.
COLORS = {name: dict(zip(("light", "dark"), colors)) for name, colors in {
    "Quixote SQL": ("#257de0", "#338ced"), "DuckDB": ("#f47230", "#e76624"), "Quixote plans": ("#00b894", "#00a888"),
    "ClickHouse local": ("#f2a600", "#d28e05"), "DataFusion": ("#ee7fac", "#e24d8b"), "Polars plans": ("#6a4ce2", "#9887ef"),
    "chDB": ("#ec4647", "#eb6263"), "Acero plans": ("#008a17", "#0aac23")}.items()}
SHAPES = {"Quixote SQL": "circle", "DuckDB": "square", "Quixote plans": "ring", "ClickHouse local": "triangle", "DataFusion": "diamond",
          "Polars plans": "cross", "chDB": "wedge", "Acero plans": "dash"}

# One row of a chart: engine, files (v1 or v2), and seconds by thread count.
Row = tuple[str, str, dict[int, float]]


PALE = 0.45


def _engine(name: str) -> tuple[str, bool]:
    """The engine of a row, and whether the row is paler: `Quixote SQL 0.5.1` is an earlier release of `Quixote SQL`."""
    engine = re.sub(r" (\d[\d.]*|development build)$", "", name)
    return engine, engine != name


class _Svg:
    def __init__(self, mode: str, title: str, subtitle: str, height: float, footer: str, large: bool = False):
        """A `large` chart has one message and few numbers, for the top of a page."""
        self.ink, self.mode = INK[mode], mode
        notes = textwrap.wrap(footer, 125)
        height += 14 * (len(notes) - 1)
        self.lines = [
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {height:.0f}" width="{WIDTH}" height="{height:.0f}" '
            f'role="img" aria-label="{html.escape(title)}" font-family="{html.escape(FONT)}">',
            f'  <rect x="0.5" y="0.5" width="{WIDTH - 1}" height="{height - 1:.0f}" rx="12" fill="{self.ink["card"]}" stroke="{self.ink["line"]}"/>']
        self.text(24, 36 if large else 32, title, size=19 if large else 15, weight=650)
        self.text(24, 59 if large else 50, subtitle, color="subtle", size=14.5 if large else 11.5)
        for i, note in enumerate(notes):
            self.text(24, height - 14 * (len(notes) - i), note, color="subtle", size=10.5)

    def text(self, x: float, y: float, value: str, *, color: str = "text", size: float = 11.5, weight: int = 400, anchor: str = "start") -> None:
        self.lines.append(f'  <text x="{x:.1f}" y="{y:.1f}" font-size="{size}" font-weight="{weight}" text-anchor="{anchor}" '
                          f'fill="{self.ink[color]}" stroke="{self.ink["card"]}" stroke-width="4" paint-order="stroke">{html.escape(value)}</text>')

    def rule(self, x1: float, y1: float, x2: float, y2: float, color: str = "line") -> None:
        self.lines.append(f'  <path d="M{x1:.1f} {y1:.1f}L{x2:.1f} {y2:.1f}" stroke="{self.ink[color]}"/>')

    def bar(self, path: str, name: str, opacity: float = 1) -> None:
        engine, earlier = _engine(name)
        opacity = PALE if earlier else opacity
        self.lines.append(f'  <path d="{path}" fill="{COLORS[engine][self.mode]}"' + (f' opacity="{opacity}"' if opacity < 1 else "") + "/>")

    def marker(self, name: str, x: float, y: float) -> None:
        engine, earlier = _engine(name)
        color, card = COLORS[engine][self.mode], self.ink["card"]
        path = {"circle": "M-4 0a4 4 0 1 0 8 0a4 4 0 1 0 -8 0Z", "ring": "M-4 0a4 4 0 1 0 8 0a4 4 0 1 0 -8 0Z", "square": "M-4 -4H4V4H-4Z",
                "triangle": "M0 -5L5 4H-5Z", "wedge": "M0 5L5 -4H-5Z", "dash": "M-6 -2.5H6V2.5H-6Z", "diamond": "M0 -5L5 0L0 5L-5 0Z",
                "cross": "M-5 -2H-2V-5H2V-2H5V2H2V5H-2V2H-5Z"}[SHAPES[engine]]
        fill, stroke = (card, color) if SHAPES[engine] == "ring" else (color, card)
        self.lines.append(f'  <path transform="translate({x:.1f} {y:.1f})" d="{path}" fill="{fill}" stroke="{stroke}" stroke-width="2" paint-order="stroke"' + (f' opacity="{PALE}"' if earlier else "") + "/>")

    def done(self) -> str:
        return "\n".join([*self.lines, "</svg>"]) + "\n"


def _legend(names: list[str]) -> tuple[list[tuple[float, float, str]], float]:
    """Where each name goes, in as many lines as it takes, and the height of the lines after the first."""
    places, x, y = [], 24.0, 72.0
    for name in names:
        width = 32 + 6.4 * len(name)
        if x + width > WIDTH - 16:
            x, y = 24.0, y + 18
        places.append((x, y, name))
        x += width
    return places, y - 72


def _ticks(largest: float) -> list[float]:
    """Round steps from zero to just above the largest value."""
    step = next(s for e in range(-3, 6) for m in (1, 2, 5) if (s := m * 10.0**e) * 6 >= largest)
    return [round(i * step, 6) for i in range(math.ceil(largest / step * 1.02) + 1)]


def _bar(x: float, y: float, width: float, height: float, way: int = 1) -> str:
    """A bar with a rounded end, to the right or, with -1, to the left."""
    r = min(4.0, width, height / 2)
    return (f"M{x:.1f} {y:.1f}H{x + way * (width - r):.1f}a{r:.1f} {r:.1f} 0 0 {int(way > 0)} {way * r:.1f} {r:.1f}V{y + height - r:.1f}"
            f"a{r:.1f} {r:.1f} 0 0 {int(way > 0)} {-way * r:.1f} {r:.1f}H{x:.1f}Z")


def totals(title: str, subtitle: str, footer: str, groups: list[tuple[str, list[tuple[str, str, float]]]], mode: str) -> str:
    """Horizontal bars at one thread count, with the V1 and V2 files of an engine side by side."""
    # A letter takes about 6.3 of 12 points. The files of a bar stand between the name and the bar.
    longest = max(len(engine) for _, rows in groups for engine, *_ in rows)
    left, right, thick = max(176, round(24 + 6.3 * longest + 36)), WIDTH - 84, 14
    ticks = _ticks(max(seconds for _, rows in groups for *_, seconds in rows))
    places, y = [], 72
    for name, rows in groups:
        y += 16
        places.append((y, name, None))
        previous = None
        for row in rows:
            y += (10 if previous is None else 2 if previous == row[0] else 8)
            places.append((y, name, row))
            previous, y = row[0], y + thick
        y += 14
    svg = _Svg(mode, title, subtitle, y + 54, footer)
    for tick in ticks:
        x = left + tick / ticks[-1] * (right - left)
        svg.rule(x, 72, x, y)
        svg.text(x, y + 16, f"{tick:g} s", color="subtle", size=10.5, anchor="middle")
    previous = None
    for top, name, row in places:
        if row is None:
            svg.text(24, top, name, color="muted", weight=650)
            previous = None
            continue
        engine, files, seconds = row
        if engine != previous:
            svg.text(24, top + 11, engine, size=12)
        previous = engine
        svg.text(left - 10, top + 11, files, color="muted", size=11, anchor="end")
        width = seconds / ticks[-1] * (right - left)
        svg.bar(_bar(left, top, width, thick), engine)
        svg.text(left + width + 7, top + 11, f"{seconds:.2f} s" if seconds < 100 else f"{seconds:.0f} s", color="muted")
    return svg.done()


def overview(title: str, subtitle: str, footer: str, groups: list[tuple[str, list[tuple[str, str, float]]]], mode: str) -> str:
    """The totals of two or three suites beside each other, with one line for each engine. Each suite has its own scale, and every bar its time."""
    names = list(dict.fromkeys(engine for _, rows in groups for engine, *_ in rows))
    left = 24 + 7.6 * max(map(len, names)) + 34
    place = (WIDTH - 16 - left) / len(groups)
    svg = _Svg(mode, title, subtitle, 108 + 50 * len(names) + 26, footer, large=True)
    for i, name in enumerate(names):
        svg.text(24, 131 + 50 * i, name, size=15, weight=650 if name.startswith("Quixote") else 400)
    for g, (suite, rows) in enumerate(groups):
        start = left + g * place
        times = {(engine, files): seconds for engine, files, seconds in rows}
        svg.text(start, 92, suite, color="muted", size=14.5, weight=650)
        for i, name in enumerate(names):
            top = 108 + 50 * i
            if not any(engine == name for engine, _ in times):
                svg.text(start, top + 23, "not measured", color="subtle", size=14)
            for j, files in enumerate(("v1", "v2")):
                if (seconds := times.get((name, files))) is not None:
                    width = seconds / max(times.values()) * (place - 86)
                    svg.text(start - 8, top + 19 * j + 13, files.upper(), color="subtle", size=12, anchor="end")
                    svg.bar(_bar(start, top + 19 * j, width, 17), name)
                    svg.text(start + width + 7, top + 19 * j + 13.5, f"{seconds:.1f} s", size=14)
    return svg.done()


def against(title: str, subtitle: str, footer: str, rows: list[tuple[str, str, tuple[float, float] | None]], names: tuple[str, str], mode: str) -> str:
    """Two engines at several places: on whose side a bar is, that engine is faster, and it says how much less time that one takes.

    A row is a group, a name, and the seconds of the two engines, or none if they take about as long. Groups have a gap between them.
    """
    middle, places, y = 450, [], 106
    for i, row in enumerate(rows):
        y += 10 if i and row[0] != rows[i - 1][0] else 0
        places.append(y)
        y += 36
    scale = 160 / max(1 - min(times) / max(times) for *_, times in rows if times)
    svg = _Svg(mode, title, subtitle, y + 34, footer, large=True)
    for name, side, anchor in ((names[1], -10, "end"), (names[0], 10, "start")):
        svg.text(middle + side, 92, f"{name} is faster", color="muted", size=14.5, weight=650, anchor=anchor)
    for (_, label, times), top in zip(rows, places):
        svg.text(24, top + 16, label, size=15)
        if times is None:
            svg.text(middle + 12, top + 16, "about the same", color="muted", size=14.5)
            continue
        way, saved = 1 if times[0] < times[1] else -1, 1 - min(times) / max(times)
        svg.bar(_bar(middle + way, top, max(1.0, saved * scale), 22, way), names[0] if way > 0 else names[1])
        svg.text(middle + way * (saved * scale + 11), top + 16, f"{saved:.0%} less time", size=14.5, anchor="start" if way > 0 else "end")
    svg.rule(middle, 100, middle, y - 8, "subtle")
    return svg.done()


def runner_up(title: str, subtitle: str, footer: str, rows: list[tuple[str, str, str, list[tuple[float, str, float]]]], ours: str, mode: str) -> str:
    """Our time as a part of the time of the next fastest engine, which each cell names. One column for each set of files.

    A row is a group, a name, a second line, and for each set of files our seconds, the other engine and its seconds.
    """
    track, columns = 186, (178, 468)
    places, y = [], 108
    for i, row in enumerate(rows):
        y += 8 if i and row[0] != rows[i - 1][0] else 0
        places.append(y)
        y += 50
    svg = _Svg(mode, title, subtitle, y + 30, footer, large=True)
    for x, files in zip(columns, ("V1 files", "V2 files")):
        svg.text(x, 92, files, color="muted", size=14.5, weight=650)
    for (_, name, below, cells), top in zip(rows, places):
        svg.text(24, top + 14, name, size=15)
        svg.text(24, top + 33, below, color="subtle", size=13.5)
        for x, (seconds, other, theirs) in zip(columns, cells):
            svg.lines.append(f'  <path d="{_bar(x, top, track, 18)}" fill="{svg.ink["subtle"]}" opacity="0.3"/>')
            svg.bar(_bar(x, top, track * seconds / theirs, 18), ours)
            svg.text(x + track + 8, top + 14, f"{seconds / theirs - 1:.0%}".replace("-", "\u2212"), size=14.5, weight=650)
            svg.text(x, top + 33, f"{seconds:.1f} s, {other} {theirs:.1f} s", color="subtle", size=13.5)
    return svg.done()


def scaling(title: str, subtitle: str, footer: str, rows: list[Row], mode: str) -> str:
    """Time by thread count, one panel for each file set, on one pair of logarithmic scales."""
    panels = [(files, [row for row in rows if row[1] == files]) for files in ("v1", "v2") if any(row[1] == files for row in rows)]
    counts = sorted({n for _, _, times in rows for n in times})
    values = [s for _, _, times in rows for s in times.values()]
    grid = [m * 10.0**e for e in range(-3, 6) for m in (1, 2, 5)]
    low, high = max(t for t in grid if t <= min(values)), min(t for t in grid if t >= max(values))
    legend, extra = _legend(list(dict.fromkeys(row[0] for row in rows)))
    top, bottom, left, gap = 122 + extra, 350 + extra, 62, 26
    width = (WIDTH - left - 26 - gap * (len(panels) - 1)) / len(panels)
    svg = _Svg(mode, title, subtitle, 426 + extra, footer)

    def y(seconds: float) -> float:
        return bottom - math.log(seconds / low) / math.log(high / low) * (bottom - top) if high > low else (top + bottom) / 2

    for x, line, engine in legend:
        svg.marker(engine, x + 5, line)
        svg.text(x + 16, line + 4, engine, color="muted")
    for i, (files, lines) in enumerate(panels):
        start = left + i * (width + gap)
        if len(panels) > 1:
            svg.text(start, top - 14, f"Files {files}", color="muted", weight=650)
        for tick in (t for t in grid if low <= t <= high):
            svg.rule(start, y(tick), start + width, y(tick))
            if i == 0:
                svg.text(left - 8, y(tick) + 4, f"{tick:g} s", color="subtle", size=10.5, anchor="end")
        inner = [start + 14 + (width - 28) * (math.log(n / counts[0]) / math.log(counts[-1] / counts[0]) if len(counts) > 1 else 0.5)
                 for n in counts]
        for n, x in zip(counts, inner):
            svg.text(x, bottom + 17, str(n), color="subtle", size=10.5, anchor="middle")
        svg.text(start + width / 2, bottom + 34, "Threads", color="muted", anchor="middle")
        for engine, _, times in reversed(lines):
            points = [(inner[counts.index(n)], y(times[n])) for n in sorted(times)]
            path = "M" + "L".join(f"{a:.1f} {b:.1f}" for a, b in points)
            name, earlier = _engine(engine)
            svg.lines.append(f'  <path d="{path}" fill="none" stroke="{COLORS[name][mode]}" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"'
                             + (f' stroke-dasharray="6 5" opacity="{PALE}"' if earlier else "") + "/>")
            for a, b in points:
                svg.marker(engine, a, b)
    return svg.done()


def queries(title: str, subtitle: str, footer: str, rows: list[tuple[str, str, dict[str, float]]], mode: str) -> str:
    """Columns for every query. V1 files are lighter than V2 files."""
    names = list(rows[0][2])
    ticks = _ticks(max(ms for *_, times in rows for ms in times.values()) / 1e3)
    legend, extra = _legend([f"{engine} ({files})" for engine, files, _ in rows])
    left, right, top, bottom, thick = 46, WIDTH - 22, 96 + extra, 318 + extra, 5
    slot = (right - left) / len(names)
    if len(rows) * (thick + 1.5) > slot - 3:
        raise ValueError(f"{title!r} has too many columns: {len(rows)} for each of {len(names)} queries")
    svg = _Svg(mode, title, subtitle, 366 + extra, footer)

    def opacity(files: str) -> float:
        return 0.5 if files == "v1" and any(row[1] == "v2" for row in rows) else 1

    for (x, line, name), (engine, files, _) in zip(legend, rows):
        svg.bar(f"M{x:.1f} {line - 6:.1f}h10v10h-10Z", engine, opacity(files))
        svg.text(x + 16, line + 3, name, color="muted")
    for tick in ticks:
        level = bottom - tick / ticks[-1] * (bottom - top)
        svg.rule(left, level, right, level)
        svg.text(left - 8, level + 4, f"{tick:g} s", color="subtle", size=10.5, anchor="end")
    for i, name in enumerate(names):
        start = left + i * slot + (slot - len(rows) * (thick + 1.5) + 1.5) / 2
        for j, (engine, files, times) in enumerate(rows):
            height = max(1.0, times[name] / 1e3 / ticks[-1] * (bottom - top))
            r, a = min(2.0, height), start + j * (thick + 1.5)
            svg.bar(f"M{a:.1f} {bottom}v{r - height:.1f}q0 {-r:.1f} {r:.1f} {-r:.1f}h{thick - 2 * r:.1f}q{r:.1f} 0 {r:.1f} {r:.1f}v{height - r:.1f}Z",
                    engine, opacity(files))
        svg.text(left + (i + 0.5) * slot, bottom + 16, name, color="muted", size=9.5, anchor="middle")
    return svg.done()
