"""Write the benchmark numbers on our pages from one checked summary.

Nobody types a time, a ratio, a version or a setting into a page. This script
collects them from a checkout of the `benchmark-data` branch, and refuses results
that a reader could not trust. It then writes them between markers in the pages:

  uv run --no-sync python scripts/publish_benchmarks.py collect build/benchmark-data
  uv run --no-sync python scripts/publish_benchmarks.py write
  uv run --no-sync python scripts/publish_benchmarks.py check

`published.toml` on that branch lists the sweeps to publish. A marker names one of
the functions of `Pages` below and its arguments:

  <!-- benchmarks: threads tpch-100/epyc-7763/warm-session --><!-- /benchmarks -->

docs/benchmarking.md says what the two conditions are. Each has tables and charts of
its own, and all of them name it.
"""
from __future__ import annotations

import argparse
from collections.abc import Iterable
import json
from pathlib import Path
import re
from statistics import median
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "scripts")]

from benchmarks.conditions import FIRST_RUN, TITLES, WARM_SESSION, condition_of  # noqa: E402
from benchmarks.engines import CONFIGURATIONS, configurations_of, ran_as_configured  # noqa: E402
import draw_benchmarks as draw  # noqa: E402
import render_benchmark_charts as charts  # noqa: E402

ASSETS = ROOT / "docs" / "user" / "assets"
SUMMARY = ASSETS / "benchmarks.json"
PAGES = [ROOT / "README.md", *sorted((ROOT / "docs" / "user").rglob("*.md"))]
BRANCH = "https://github.com/kenn-io/quixote/tree/benchmark-data"
MARKER = re.compile(r"(<!-- benchmarks: (?P<call>[^>]+?) -->)(?P<body>(?:(?!<!-- benchmarks).)*?)(<!-- /benchmarks -->)", re.DOTALL)

# Rounds of one engine may differ by this much. We usually see 1% to 2%.
ROUND_MARGIN = 0.05
# These have a client that the suites can time beside our script (bench_client.py).
CHECKED_ENGINES = {"duckdb", "datafusion"}
# By CPU model and the number of CPUs that the system shows.
MACHINES = {
    ("AMD EPYC 7763 64-Core Processor", 256): ("epyc-7763", "AMD EPYC 7763"),
    ("AMD Ryzen AI 9 HX 370 w/ Radeon 890M", 24): ("ryzen-ai-9-hx-370", "AMD Ryzen AI 9 HX 370"),
    ("arm", 18): ("m5max", "Apple M5 Max"),
}
DATA = {"tpch-1": "TPC-H SF 1", "tpch-10": "TPC-H SF 10", "tpch-100": "TPC-H SF 100", "clickbench": "ClickBench"}
MEANS = {FIRST_RUN: "Each query runs in a new process. The time includes registering its tables.",
         WARM_SESSION: "Each query has run once before we time it."}
# Label, settings, and what stays in memory between queries.
OURS = {
    "quixote": ("Quixote plans", "hand-written plans", "nothing"),
    "quixote-sql": ("Quixote SQL", "default settings", "nothing"),
    "quixote-sql-open": ("Quixote SQL", "opened scans", "footers"),
    "quixote-sql-open-keys": ("Quixote SQL with declared keys", "opened scans, declared primary keys", "footers"),
    "polars": ("Polars plans", "hand-written lazy queries", "nothing"),
}


def _label(engine: str) -> str:
    return OURS[engine][0] if engine in OURS else CONFIGURATIONS[engine].label.split(" (")[0]


def _place(table: str) -> str:
    """tpch-100/epyc-7763/first-run for tpch-100/epyc-7763/first-run/v1."""
    return "/".join(table.split("/")[:3])


def _parts(place: str) -> tuple[str, str, str]:
    """The data, the machine and the condition of a table, as a reader should see them."""
    try:
        data, machine, condition = place.split("/")
        return DATA[data], dict(MACHINES.values())[machine], TITLES[condition]
    except (KeyError, ValueError):
        raise ValueError(f"{place!r} does not name the data, the machine and the condition, as in "
                         "tpch-100/epyc-7763/warm-session") from None


def _shown(show: dict, table: str) -> list[str]:
    """The engines that the pages show for a table, in order. One machine can have a list of its own."""
    return show.get("/".join(table.split("/")[:2])) or show.get(re.split("[-/]", table)[0], [])


def _load(directory: Path) -> dict:
    """One suite's reports, checked as for a chart: complete, unchanged, verified, clean and quiet."""
    suite = json.loads((directory / "suite.json").read_text())
    clickbench = suite.get("benchmark") == "clickbench"
    loaded = (charts._load_single_clickbench if clickbench else charts._load_single_scaling)(directory)
    host = suite["host"]
    machine, _ = MACHINES[host["cpu_model"], host["visible_cpus"]]
    if suite["pin"] != "physical" and not charts._is_macos_suite(suite):
        raise ValueError(f"{directory}: the engines were not bound to cores, so nobody can say how many they had")
    if any(report.get("summary", {}).get("simd_ok") is False for series in loaded["reports"].values() for report in series.values()):
        raise ValueError(f"{directory}: Quixote ran without its vector code")
    for engine, series in loaded["reports"].items():
        if not all(ran_as_configured(engine, report) for report in series.values()):
            raise ValueError(f"{directory}: {engine} ran with other settings than benchmarks/engines.py has, which the page would show")
    if any((run.get("environment") or run.get("host_env") or {}).get("temporary_file_system") in ("tmpfs", "ramfs") for run in suite["runs"]):
        raise ValueError(f"{directory}: temporary files went into memory, so a query that needs them had less memory than another")
    files = (suite.get("rewrite") or {}).get("parquet_version")
    # V1 files that DuckDB wrote are a control, not the published V1 files.
    files = {None: "v1", "V1": "v1-duckdb", "V2": "v2"}[files]
    settings = {k: suite.get(k) for k in ("timed_runs", "io_threads", "memory_limit", "query_memory_limit", "max_spill_bytes")}
    return {**loaded, "table": f"{'clickbench' if clickbench else 'tpch-' + suite['data_scale']}/{machine}/{condition_of(suite, directory)}/{files}",
            "settings": settings}


def _pool(name: str, rounds: list[dict]) -> dict:
    """The median of every timed run of every round, per query."""
    totals = [round(r["total_median_ms"] / 1e3, 3) for r in rounds]
    if max(totals) / min(totals) - 1 > ROUND_MARGIN:
        raise ValueError(f"{name}: the rounds differ by more than {ROUND_MARGIN:.0%} ({totals} s). Measure another one. "
                         "To leave out a disturbed round, take it off the list and say so on the branch")
    queries: dict[str, list[float]] = {}
    for report in rounds:
        for q in report["queries"]:
            queries.setdefault(q["query"], []).extend(q["samples_ms"])
    medians = {q: round(median(samples), 3) for q, samples in sorted(queries.items())}
    registering = {}
    for report in rounds:
        for q in report["queries"]:
            registering.setdefault(q["query"], []).extend(q.get("register_ms") or [])
    peaks = [q["peak_working_bytes"] for r in rounds for q in r["queries"] if q.get("peak_working_bytes")]
    return {"total_s": round(sum(medians.values()) / 1e3, 3), "rounds_s": totals, "queries_ms": medians,
            **({"register_s": round(sum(map(median, registering.values())) / 1e3, 3)} if all(registering.values()) else {}),
            **({"peak_bytes": max(peaks)} if peaks else {})}


def _measured(table: str) -> str:
    """The data and the condition: a script that is fair in one condition may not be in the other."""
    data, _, condition, _ = table.split("/")
    return f"{data}/{condition}"


def _client_checks(name: str, loaded: dict) -> set[tuple[str, str, str]]:
    """The engines that ran about as fast through our script as through their own client."""
    passed = set()
    for engine, check in loaded["suite"].get("client_checks", {}).items():
        if not check["ok"]:
            raise ValueError(f"{name}: our script made {engine} slower than its own client did")
        passed.add((_measured(loaded["table"]), engine, check["version"]))
    return passed


def collect(data: Path) -> dict:
    """Read the sweeps that published.toml lists, and refuse them unless a reader could check them."""
    spec = tomllib.loads((data / "published.toml").read_text())
    # Someone who knows the other engines has to have looked at how we ran them.
    if not (data / spec["review"]).read_text().strip():
        raise ValueError(f"{spec['review']} is empty")
    for shown in spec["show"].values():
        labels = [_label(engine) for engine in shown]
        if len(set(labels)) < len(labels) or "quixote-sql-open-keys" in shown:
            raise ValueError(f"[show] needs one row for each engine, without declared keys: {', '.join(shown)}")
    tables: dict[str, dict] = {}
    checked: set[tuple[str, str, str]] = set()
    cores: dict[tuple[str, int], list[int]] = {}
    seen: set[Path] = set()
    for sweep in spec["sweep"]:
        names = sweep["rounds"]
        paths = [(data / name).resolve() for name in names]
        if len(set(paths)) < len(paths) or seen & set(paths):
            raise ValueError(f"{names[0]}: the same round twice")
        seen |= set(paths)
        rounds = [_load(path) for path in paths]
        first = rounds[0]
        table = tables.setdefault(first["table"], {"dataset_sha256": first["suite"]["dataset_sha256"], "engines": {}, "sources": []})
        for name, loaded in zip(names, rounds):
            suite = loaded["suite"]
            if loaded["table"] != first["table"] or suite["dataset_sha256"] != table["dataset_sha256"]:
                raise ValueError(f"{name} did not read the same files on the same machine and in the same condition as {names[0]}")
            if loaded["settings"] != first["settings"]:
                raise ValueError(f"{name} ran with other settings than {names[0]}")
            for threads, cpus in loaded["placements"].items():
                if cores.setdefault((_place(first["table"]), threads), cpus) != cpus:
                    raise ValueError(f"{name} used other cores at {threads} threads than the sweeps before it")
            checked |= _client_checks(name, loaded)
            # Older suites do not name the exact files.
            table.setdefault("manifest", suite.get("manifest_sha256"))
            table.setdefault("source_manifest", (suite.get("rewrite") or {}).get("source_manifest_sha256"))
        table["sources"] += names
        for engine in dict.fromkeys(e for r in rounds for e in r["reports"]):
            with_engine = [r for r in rounds if engine in r["reports"]]
            versions = {r["versions"][engine] for r in with_engine}
            commits = {r["commits"][engine] for r in with_engine}
            if engine in table["engines"] or len(versions) > 1 or (engine.startswith("quixote") and len(commits) > 1):
                raise ValueError(f"{names[0]}: {engine} has two sweeps, versions or commits in {first['table']}")
            threads = sorted({n for r in with_engine for n in r["reports"][engine]}, reverse=True)
            cells = {str(n): _pool(f"{names[0]}: {engine} at {n} threads",
                                   [r["reports"][engine][n] for r in with_engine if n in r["reports"][engine]]) for n in threads}
            if engine in _shown(spec["show"], first["table"]) and len(cells[str(threads[0])]["rounds_s"]) < 2:
                raise ValueError(f"{names[0]}: {engine} has only one round at {threads[0]} threads")
            table["engines"][engine] = {"version": versions.pop(), "commit": commits.pop(), "threads": cells}
    for name, table in tables.items():
        original = tables.get(f"{_place(name)}/v1", {}).get("manifest")
        if table["source_manifest"] and original and table["source_manifest"] != original:
            raise ValueError(f"the files of {name} were not made from the v1 files beside them")
        for engine, result in table["engines"].items():
            if engine not in CONFIGURATIONS:
                continue
            benchmark, version, family = _measured(name), result["version"], CONFIGURATIONS[engine].engine
            if family in CHECKED_ENGINES and (benchmark, engine, version) not in checked:
                raise ValueError(f"{name}: no sweep of {benchmark} compared {engine} {version} with a run through its own client")
            defaults = configurations_of(family)[0]
            if not any(t["engines"].get(defaults, {}).get("version") == version for n, t in tables.items()
                       if re.split("[-/]", n)[0] == re.split("[-/]", name)[0]):
                raise ValueError(f"{name} has {engine} {version}, but no sweep of this benchmark has the defaults, {defaults}")
    return {"review": spec["review"], "show": spec["show"], "both_files": spec.get("both_files", []),
            "gaps": spec.get("gap", []), "charts": spec.get("chart", []), "tables": tables}


def _seconds(value: float) -> str:
    return f"{value:.2f} s"


def _milliseconds(value: float) -> str:
    return f"{value:.0f} ms" if round(value) < 1000 else f"{value / 1e3:.2f} s"


class Pages:
    """What a marker can ask for. Each method returns Markdown."""

    def __init__(self, summary: dict):
        self.summary = summary

    def _cell(self, table: str, threads: str, engine: str) -> dict:
        try:
            return self.summary["tables"][table]["engines"][engine]["threads"][str(threads)]
        except KeyError:
            raise ValueError(f"there is no result for {engine} at {threads} threads in {table}") from None

    def _caption(self, place: str, engines: Iterable[str]) -> list[str]:
        """What stands above every table, so that nobody reads one condition for the other."""
        data, machine, condition = _parts(place)
        own_client = [_label(e) for e in dict.fromkeys(engines) if e in CONFIGURATIONS and CONFIGURATIONS[e].engine == "clickhouse"]
        note = f" {own_client[0]} starts a process for each query here too, and runs the query once untimed in it." \
            if own_client and condition == TITLES[WARM_SESSION] else ""
        return [f"**{condition}**, {data}, {machine}. {MEANS[place.split('/')[2]]}{note}", ""]

    def _gap(self, table: str, engine: str, threads: int) -> str:
        for gap in self.summary["gaps"]:
            if f"{table}/".startswith(f"{gap['table']}/") and gap["engine"] == engine and threads in gap["threads"]:
                return gap["reason"]
        raise ValueError(f"{engine} has no result at {threads} threads in {table}; add one, or a [[gap]] with the reason")

    def _rows(self, place: str) -> list[tuple[str, str, dict]]:
        """(engine, files, result) for each engine that the pages show on one machine, v1 before v2.

        Every engine has a row for v1, and those in both_files have one for v2. A row without
        results needs a reason, so nothing is left out silently.
        """
        tables = {files: self.summary["tables"].get(f"{place}/{files}") for files in ("v1", "v2")}
        if not any(tables.values()):
            raise ValueError(f"there are no results for {place}")
        nothing = {"version": "", "threads": {}}
        return [(engine, files, (table or {"engines": {}})["engines"].get(engine, nothing))
                for engine in _shown(self.summary["show"], place) for files, table in tables.items()
                if files == "v1" or engine in self.summary["both_files"] or (table and engine in table["engines"])]

    def threads(self, place: str) -> str:
        """Total time of each engine and file set, by thread count."""
        rows, notes, once = self._rows(place), {}, False
        counts = sorted({int(n) for _, _, result in rows for n in result["threads"]}, reverse=True)
        lines = [*self._caption(place, (engine for engine, *_ in rows)),
                 "| Engine | Files | " + " | ".join(f"{n} threads" if n > 1 else "1 thread" for n in counts) + " |",
                 "| --- | --- |" + " ---: |" * len(counts)]
        for engine, files, result in rows:
            cells = []
            for n in counts:
                cell = result["threads"].get(str(n))
                if cell is None:
                    missing = notes.setdefault((_label(engine), self._gap(f"{place}/{files}", engine, n)), [])
                    if n not in missing:
                        missing.append(n)
                    cells.append("not measured")
                else:
                    single = len(cell["rounds_s"]) == 1
                    once |= single
                    cells.append(_seconds(cell["total_s"]) + ("*" if single else ""))
            lines.append(f"| {_label(engine)} {result['version']}".rstrip() + f" | {files} | " + " | ".join(cells) + " |")
        if once:
            lines += ["", "\\* One round. All other times are medians over at least two."]
        for (label, reason), missing in notes.items():
            count = ", ".join(map(str, missing)) + (" threads" if missing != [1] else " thread")
            lines += ["", f"{label}, {count}: {reason}"]
        return "\n".join(lines)

    def queries(self, place: str, threads: str) -> str:
        """Time of every query, one column for each engine and file set."""
        columns = [(f"{_label(engine)} ({files})", self._cell(f"{place}/{files}", threads, engine))
                   for engine, files, _ in self._rows(place)]
        lines = [*self._caption(place, (engine for engine, *_ in self._rows(place))),
                 "| Query | " + " | ".join(name for name, _ in columns) + " |", "| --- |" + " ---: |" * len(columns)]
        for query in columns[0][1]["queries_ms"]:
            lines.append(f"| {query} | " + " | ".join(_milliseconds(cell["queries_ms"][query]) for _, cell in columns) + " |")
        return "\n".join([*lines, "| **Total** | " + " | ".join(_seconds(cell["total_s"]) for _, cell in columns) + " |"])

    def registering(self, place: str, threads: str) -> str:
        """How much of a first run is registering the tables."""
        lines = [*self._caption(place, ()), "| Engine | Files | Total | Of which registering tables |", "| --- | --- | ---: | ---: |"]
        for engine, files, result in self._rows(place):
            cell = self._cell(f"{place}/{files}", threads, engine)
            if "register_s" not in cell:
                raise ValueError(f"{place} does not time the registering of tables")
            lines.append(f"| {_label(engine)} {result['version']} | {files} | {_seconds(cell['total_s'])} | {_seconds(cell['register_s'])} |")
        return "\n".join(lines)

    def settings(self, table: str, threads: str) -> str:
        """Every configuration that we measured, with its settings, what it keeps in memory and its time."""
        engines = self.summary["tables"][table]["engines"]
        lines = [*self._caption(_place(table), engines), "| Engine | Settings | Stays in memory between queries | Total |", "| --- | --- | --- | ---: |"]
        for engine, result in engines.items():
            if threads in result["threads"]:
                if engine in OURS:
                    _, settings, keeps = OURS[engine]
                else:
                    c = CONFIGURATIONS[engine]
                    settings, keeps = f"[{c.settings}]({c.link})" if c.link else c.settings, c.keeps
                total = _seconds(result["threads"][threads]["total_s"])
                lines.append(f"| {_label(engine)} {result['version']} | {settings} | {keeps} | {total} |")
        return "\n".join(lines)

    def sources(self) -> str:
        """Where the raw results of each table are, and the review of the settings."""
        return "\n".join([*(f"- `{name}`: " + ", ".join(f"[{source}]({BRANCH}/{source})" for source in table["sources"])
                            for name, table in self.summary["tables"].items()),
                          f"- [Review of the settings]({BRANCH.replace('/tree/', '/blob/')}/{self.summary['review']})"])

    def time(self, table: str, threads: str, engine: str) -> str:
        return _seconds(self._cell(table, threads, engine)["total_s"])

    def peak(self, table: str, threads: str, engine: str) -> str:
        """The largest working memory of any query."""
        if (peak := self._cell(table, threads, engine).get("peak_bytes")) is None:
            raise ValueError(f"{engine} does not report its memory")
        return f"{peak / 2**30:.1f} GiB" if peak >= 2**30 else f"{peak / 2**20:.0f} MiB"

    def ratio(self, table: str, threads: str, engine: str, other: str) -> str:
        """For a sentence such as "DuckDB takes ... Quixote", on the same files. Differences that rounds show too do not count."""
        a, b = self._cell(table, threads, engine), self._cell(table, threads, other)
        # One round says nothing about its spread, so assume the most that we accept.
        spread = max(max(c["rounds_s"]) / min(c["rounds_s"]) - 1 if len(c["rounds_s"]) > 1 else ROUND_MARGIN for c in (a, b))
        value = a["total_s"] / b["total_s"]
        equal = max(value, 1 / value) - 1 <= max(spread, 0.01)
        return "about as long as" if equal else f"{value:.2f} times as long as"


def render(call: str, summary: dict) -> str:
    name, *arguments = call.split()
    function = None if name.startswith("_") else getattr(Pages(summary), name, None)
    if function is None:
        raise ValueError(f"a benchmark marker asks for {name!r}, which does not exist")
    return function(*arguments)


def charts_of(summary: dict) -> dict[str, str]:
    """File name and SVG of every chart in the summary, in light and dark."""
    pages, drawings = Pages(summary), {}
    for chart in summary["charts"]:
        kind, (place, threads) = chart["kind"], chart["at"][0]
        _, machine, condition = _parts(place)
        if any(_parts(at)[2] != condition for at, _ in chart["at"]):
            raise ValueError(f"{chart['name']}: one chart cannot show both conditions")
        title = f"{condition}: {chart['title']}"
        if kind == "totals":
            subtitle, drawn, data = "Total of all queries, lower is better", [], []
            for at, n in chart["at"]:
                rows = [row for row in pages._rows(at) if str(n) in row[2]["threads"] or not pages._gap(f"{at}/{row[1]}", row[0], n)]
                data.append((f"{_parts(at)[1]}, {n} threads", [(_label(e), files, r["threads"][str(n)]["total_s"]) for e, files, r in rows]))
                drawn += rows
        elif kind == "scaling":
            subtitle = f"{machine}, logarithmic scales, lower is better"
            drawn = [row for row in pages._rows(place) if row[2]["threads"]]
            data = [(_label(e), files, {int(n): cell["total_s"] for n, cell in r["threads"].items()}) for e, files, r in drawn]
        else:
            subtitle = f"{machine}, {threads} threads, lower is better"
            drawn = [row for row in pages._rows(place) if row[0] in chart["engines"]]
            if missing := set(chart["engines"]) - {row[0] for row in drawn}:
                raise ValueError(f"{chart['name']}: the pages do not show {', '.join(sorted(missing))}")
            data = [(_label(e), files, pages._cell(f"{place}/{files}", threads, e)["queries_ms"]) for e, files, _ in drawn]
        versions = dict.fromkeys(f"{_label(engine)} {result['version']}" for engine, _, result in drawn)
        footer = "Medians of all runs. " + ", ".join(versions) + "."
        for mode in ("light", "dark"):
            drawings[f"{chart['name']}-{mode}.svg"] = getattr(draw, kind)(title, subtitle, footer, data, mode)
    return drawings


def update(pages: list[Path], summary: dict | None, *, write: bool) -> list[Path]:
    """The pages whose numbers differ from the summary. With `write`, correct them."""
    changed = {}

    def replace(match: re.Match) -> str:
        if summary is None:
            raise ValueError(f"{SUMMARY.name} is missing")
        body = render(match["call"], summary)
        return match[1] + (f"\n\n{body}\n\n" if "\n" in body else body) + match[4]

    for page in pages:
        old = page.read_text()
        if re.search(r"<!--\s*/?\s*benchmarks?\b", MARKER.sub("", old)):
            raise ValueError(f"{page}: a benchmark marker has no partner, or is misspelled")
        if (new := MARKER.sub(replace, old)) != old:
            changed[page] = new
    if write:
        for page, new in changed.items():
            page.write_text(new)
    return list(changed)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("collect", help="Write the summary from a checkout of benchmark-data").add_argument("data", type=Path)
    commands.add_parser("write", help="Write the summary's numbers into the pages")
    commands.add_parser("check", help="Fail if a page differs from the summary")
    args = parser.parse_args()
    if args.command == "collect":
        SUMMARY.write_text(json.dumps(collect(args.data), indent=1) + "\n")
        return
    summary, writing = json.loads(SUMMARY.read_text()) if SUMMARY.exists() else None, args.command == "write"
    changed = update(PAGES, summary, write=writing)
    for name, svg in (charts_of(summary) if summary else {}).items():
        path = ASSETS / name
        if not path.exists() or path.read_text() != svg:
            changed.append(path)
            if writing:
                path.write_text(svg)
    for path in changed:
        print(f"{'Updated' if writing else 'Differs from the summary'}: {path.relative_to(ROOT)}")
    if changed and not writing:
        parser.exit(1, "Run scripts/publish_benchmarks.py write. Do not edit these numbers by hand.\n")


if __name__ == "__main__":
    main()
