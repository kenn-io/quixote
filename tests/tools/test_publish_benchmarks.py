"""Published benchmark numbers come from checked suite output, and pages cannot drift from them."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import sys
import xml.etree.ElementTree as ET

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
import draw_benchmarks as draw
import publish_benchmarks as publish
from benchmarks.conditions import FIRST_RUN, WARM_SESSION
from benchmarks.engines import CONFIGURATIONS

CACHED, OPENED = "duckdb-metadata-cache", "quixote-sql-open"
PLACE = "tpch-100/epyc-7763/warm-session"
WARM = "**Warm session**, {}, AMD EPYC 7763. Each query has run once before we time it.\n\n"
HOST = {"platform": "Linux-7", "machine": "x86_64", "cpu_model": "AMD EPYC 7763 64-Core Processor", "visible_cpus": 256}
RUNS = {("duckdb", 64): 200.0, (CACHED, 64): 150.0, (OPENED, 64): 100.0}


def write_suite(directory: Path, runs: dict[tuple[str, int], float | list[float]], *, clickbench: bool = False, clients: dict | None = None,
                options: dict | None = None, condition: str | None = WARM_SESSION,
                first_core: int = 0, other_cpus: float = 0.01, temporary: str = "ext4", commit: str = "f" * 40, **changes) -> None:
    """One suite in which every query of a run takes the given time, or the given samples."""
    directory.mkdir(parents=True)
    records, named = [], {"condition": condition} if condition else {}
    for (engine, threads), ms in runs.items():
        samples = ms if isinstance(ms, list) else [ms] * 3
        middle = sorted(samples)[1]
        queries = [{"query": f"Q{n:02d}", "status": "pass", "median_ms": middle, "samples_ms": samples,
                    **({"peak_working_bytes": 300 << 20} if engine == OPENED else {}),
                    **({"register_ms": [ms / 10 for ms in samples]} if condition == FIRST_RUN else {})}
                   for n in (range(43) if clickbench else range(1, 23))]
        raw = json.dumps({**named, "engine": engine, "version": "1.0", "threads": threads, "runs": 3, "queries": queries,
                          "total_median_ms": len(queries) * middle,
                          "settings": {"options": CONFIGURATIONS[engine].options if engine in CONFIGURATIONS and options is None else options}}).encode()
        name = f"{engine}-{threads}t-{condition}.json" if condition else f"{engine}-{threads}t.json"
        (directory / name).write_bytes(raw)
        cpus = list(range(first_core, first_core + threads))
        records.append({"engine": engine, "threads": threads, "status": "ok", "result": name, "sha256": hashlib.sha256(raw).hexdigest(),
                        "host_env" if clickbench else "environment": {"temporary_file_system": temporary},
                        **({"pinned_cpus": cpus, "other_busy_cpus": other_cpus} if clickbench else
                           {"cpus": cpus, "other_cpu_s": other_cpus * 10, "wall_s": 10.0})})
    checks = {engine: {"ok": True, "version": "1.0"} for engine, _ in runs if engine.startswith("duckdb")}
    suite = {**named, "source": {"commit": commit, "dirty": False}, "host": HOST, "dataset_sha256": "a" * 64, "manifest_sha256": "1" * 64,
             "timed_runs": 3, "pin": "physical", "numa_node": 0, "runs": records, "client_checks": checks if clients is None else clients,
             **({"benchmark": "clickbench"} if clickbench else {"data_scale": "100"}), **changes}
    (directory / "suite.json").write_text(json.dumps(suite))


V2 = {"dataset_sha256": "b" * 64, "rewrite": {"parquet_version": "V2", "writer": "duckdb", "source_manifest_sha256": "1" * 64}}


@pytest.fixture
def data(tmp_path: Path) -> Path:
    """A benchmark-data checkout that may be published."""
    for r, x in ((1, 1.0), (2, 1.02)):
        write_suite(tmp_path / f"v1-{r}", {k: ms * x for k, ms in RUNS.items()})
        write_suite(tmp_path / f"v2-{r}", {(CACHED, 64): 90.0, (OPENED, 64): 100.0}, **V2)
    (tmp_path / "review.md").write_text("What would each engine's authors suggest?")
    describe(tmp_path)
    return tmp_path


def describe(data: Path, *sweeps: list[str], extra: str = "", show: tuple[str, ...] = (CACHED, OPENED)) -> None:
    (data / "published.toml").write_text(
        f'review = "review.md"\nboth_files = {json.dumps([CACHED, OPENED])}\n[show]\ntpch = {json.dumps(show)}\nclickbench = {json.dumps(show)}\n' + extra
        + "".join(f"[[sweep]]\nrounds = {json.dumps(rounds)}\n" for rounds in sweeps or (["v1-1", "v1-2"], ["v2-1", "v2-2"])))


def test_totals_are_medians_over_the_runs_of_all_rounds(data: Path):
    write_suite(data / "a", {**RUNS, (CACHED, 64): [100.0, 100.0, 190.0]})
    write_suite(data / "b", {**RUNS, (CACHED, 64): [104.0, 104.0, 104.0]})
    describe(data, ["a", "b"])
    table = publish.collect(data)["tables"]["tpch-100/epyc-7763/warm-session/v1"]
    # Of 100, 100, 104, 104, 104 and 190 ms for each of 22 queries.
    assert table["engines"][CACHED]["threads"]["64"]["queries_ms"]["Q01"] == 104.0
    assert (table["engines"][CACHED]["threads"]["64"]["rounds_s"], table["engines"][CACHED]["threads"]["64"]["total_s"]) == ([2.2, 2.288], 2.288)


def test_a_table_has_a_row_for_each_engine_and_file_set(data: Path):
    write_suite(data / "low", {(CACHED, 8): 900.0, (OPENED, 8): 800.0})
    gaps = "".join(f'[[gap]]\ntable = "{table}"\nengine = "{engine}"\nthreads = {threads}\nreason = "{reason}"\n' for table, engine, threads, reason in (
        (PLACE, "chdb", [64, 8], "It needs a longer slot."), ("tpch-100/epyc-7763/warm-session/v2", CACHED, [8], "Not yet."),
        ("tpch-100/epyc-7763/warm-session/v2", OPENED, [8], "Not yet."), ("tpch-10", "chdb", [64], "Another scale.")))
    describe(data, ["v1-1", "v1-2", "low"], ["v2-1", "v2-2"], extra=gaps, show=(CACHED, OPENED, "chdb"))
    assert publish.render("threads tpch-100/epyc-7763/warm-session", publish.collect(data)) == WARM.format("TPC-H SF 100") + """\
| Engine | Files | 64 threads | 8 threads |
| --- | --- | ---: | ---: |
| DuckDB 1.0 | v1 | 3.33 s | 19.80 s* |
| DuckDB 1.0 | v2 | 1.98 s | not measured |
| Quixote SQL 1.0 | v1 | 2.22 s | 17.60 s* |
| Quixote SQL 1.0 | v2 | 2.20 s | not measured |
| chDB | v1 | not measured | not measured |

\\* One round. All other times are medians over at least two.

DuckDB, 8 threads: Not yet.

Quixote SQL, 8 threads: Not yet.

chDB, 64, 8 threads: It needs a longer slot."""


@pytest.mark.parametrize("call", ["threads tpch-100/epyc-7763/warm-session", "queries tpch-100/epyc-7763/warm-session 64"])
def test_a_missing_file_set_needs_a_reason(data: Path, call: str):
    write_suite(data / "ours-1", {(OPENED, 64): 100.0}, **V2)
    write_suite(data / "ours-2", {(OPENED, 64): 100.0}, **V2)
    describe(data, ["v1-1", "v1-2"], ["ours-1", "ours-2"], extra='[[gap]]\ntable = "tpch-10"\nengine = "duckdb-metadata-cache"\nthreads = [64]\nreason = "x"\n')
    with pytest.raises(ValueError, match="duckdb-metadata-cache"):
        publish.render(call, publish.collect(data))


def test_other_markers(data: Path):
    write_suite(data / "cb-1", {**RUNS, (OPENED, 64): 999.6}, clickbench=True)
    write_suite(data / "cb-2", {**RUNS, (OPENED, 64): 999.6}, clickbench=True)
    describe(data, ["v1-1", "v1-2"], ["v2-1", "v2-2"], ["cb-1", "cb-2"])
    summary, table = publish.collect(data), "tpch-100/epyc-7763/warm-session/v1"
    assert publish.render(f"time clickbench/epyc-7763/warm-session/v1 64 {CACHED}", summary) == "6.45 s"
    assert publish.render(f"peak {table} 64 {OPENED}", summary) == "300 MiB"
    settings = publish.render(f"settings {table} 64", summary).splitlines()
    assert settings[4] == "| DuckDB 1.0 | default settings | nothing | 4.44 s |"
    assert settings[5].startswith("| DuckDB 1.0 | [parquet_metadata_cache = true](https://duckdb.org/") and settings[5].endswith("| footers | 3.33 s |")
    assert settings[6] == "| Quixote SQL 1.0 | opened scans | footers | 2.22 s |"
    sources = publish.render("sources", summary)
    assert f"- `{table}`: [v1-1]({publish.BRANCH}/v1-1), [v1-2]({publish.BRANCH}/v1-2)\n" in sources and sources.endswith("/review.md)")
    summary["both_files"] = []
    assert "| Q00 | 150 ms | 1.00 s |" in publish.render("queries clickbench/epyc-7763/warm-session 64", summary)
    for wrong in ("threads tpch-100/other", "guess", "_rows tpch-100/epyc-7763/warm-session", f"peak {table} 64 {CACHED}", f"time {table} 8 {CACHED}"):
        with pytest.raises(ValueError):
            publish.render(wrong, summary)


@pytest.fixture
def both(data: Path) -> Path:
    """The same engines in both conditions."""
    for r in (1, 2):
        write_suite(data / f"first-{r}", {k: ms * 2 for k, ms in RUNS.items()}, condition=FIRST_RUN)
    describe(data, ["v1-1", "v1-2"], ["v2-1", "v2-2"], ["first-1", "first-2"],
             extra=CHARTS + """
[[chart]]
name = "first"
kind = "totals"
title = "TPC-H"
at = [["tpch-100/epyc-7763/first-run", 64]]
""")
    return data


def test_every_table_and_chart_names_its_condition_and_shows_no_other(both: Path):
    summary = publish.collect(both)
    summary["both_files"] = []
    first = publish.render("threads tpch-100/epyc-7763/first-run", summary)
    assert first.startswith("**First run**, TPC-H SF 100, AMD EPYC 7763. Each query runs in a new process. The time includes registering its tables.\n")
    assert "| DuckDB 1.0 | v1 | 6.60 s |" in first and "3.33 s" not in first
    warm = publish.render(f"threads {PLACE}", summary)
    assert warm.startswith("**Warm session**") and "| DuckDB 1.0 | v1 | 3.33 s |" in warm and "6.60 s" not in warm
    assert "| DuckDB 1.0 | v1 | 6.60 s | 0.66 s |" in publish.render("registering tpch-100/epyc-7763/first-run 64", summary)
    drawn = publish.charts_of(summary)
    assert "First run: TPC-H" in _texts(drawn["first-light.svg"]) and "Warm session: TPC-H & more" in _texts(drawn["scaling-dark.svg"])


def test_a_table_or_chart_without_one_condition_is_refused(both: Path):
    summary = publish.collect(both)
    for call in ("threads tpch-100/epyc-7763", "queries tpch-100/epyc-7763 64", f"registering {PLACE} 64"):
        with pytest.raises(ValueError):
            publish.render(call, summary)
    summary["charts"][-1]["at"].append([PLACE, 64])
    with pytest.raises(ValueError, match="cannot show both conditions"):
        publish.charts_of(summary)
    write_suite(both / "unnamed", RUNS, condition=None)
    describe(both, ["v1-1", "unnamed"])
    with pytest.raises(ValueError, match="does not say whether it is a first run or a warm session"):
        publish.collect(both)
    describe(both, ["v1-1", "first-1"])
    with pytest.raises(ValueError, match="in the same condition"):
        publish.collect(both)


@pytest.mark.parametrize("ours, theirs, expected", [
    ([10.0, 10.2], [15.0, 15.1], ("0.67 times as long as", "1.49 times as long as")),
    ([10.0, 10.4], [10.4, 10.4], ("about as long as", "about as long as")),
    ([10.0, 10.0], [10.41, 10.41], ("0.96 times as long as", "1.04 times as long as")),
    ([10.0, 10.0], [10.05, 10.05], ("about as long as", "about as long as")),
    ([10.0], [10.4, 10.4], ("about as long as", "about as long as")),  # One round says nothing about its spread.
])
def test_small_differences_are_equal_in_both_directions(ours, theirs, expected):
    engines = {name: {"threads": {"64": {"rounds_s": rounds, "total_s": sum(rounds) / len(rounds)}}} for name, rounds in (("a", ours), ("b", theirs))}
    summary = {"tables": {"t": {"engines": engines}}}
    assert (publish.render("ratio t 64 a b", summary), publish.render("ratio t 64 b a", summary)) == expected


@pytest.mark.parametrize("sweeps, suite, message", [
    ((["v1-1"],), {}, "only one round"),
    ((["v1-1", "./v1-1"],), {}, "same round twice"),
    ((["v1-1", "v1-2"], ["v1-1/"]), {}, "same round twice"),
    ((["v1-1", "v1-2", "new"],), {"runs": {**RUNS, (CACHED, 64): 170.0}}, "rounds differ by"),
    ((["v1-1", "new"],), {"dataset_sha256": "c" * 64}, "did not read the same files"),
    ((["v1-1", "new"],), {"query_memory_limit": "1 GiB"}, "other settings"),
    ((["v1-1", "new"],), {"commit": "e" * 40}, "commits"),
    ((["v1-1", "new"],), {"pin": "none"}, "not bound to cores"),
    ((["v1-1", "new"],), {"options": {"older": "setting"}}, "other settings than benchmarks/engines.py"),
    ((["v1-1", "new"],), {"other_cpus": 6.0}, "other processes used"),
    ((["v1-1", "new"],), {"temporary": "tmpfs"}, "temporary files went into memory"),
    ((["v1-1", "v1-2"], ["new", "v2-2"]), {**V2, "runs": {(CACHED, 64): 90.0}, "first_core": 64}, "other cores at 64 threads"),
    ((["v1-1", "v1-2"], ["new"]), {**V2, "rewrite": {**V2["rewrite"], "source_manifest_sha256": "2" * 64}}, "not made from the v1 files"),
    ((["v1-1", "new"],), {"clients": {CACHED: {"ok": False, "version": "1.0"}}}, "slower than its own client"),
])
def test_a_sweep_that_cannot_be_trusted_is_refused(data: Path, sweeps, suite: dict, message: str):
    write_suite(data / "new", **{"runs": RUNS, **suite})
    describe(data, *sweeps, show=(CACHED,) if message in ("only one round", "rounds differ by") else ())
    with pytest.raises(ValueError, match=message):
        publish.collect(data)


@pytest.mark.parametrize("clients", [{}, {CACHED: {"ok": True, "version": "0.9"}}])
def test_a_client_check_counts_only_for_its_benchmark_and_version(data: Path, clients: dict):
    write_suite(data / "a", {(CACHED, 64): 150.0}, clients=clients, data_scale="10")
    write_suite(data / "b", {(CACHED, 64): 150.0}, clients={}, data_scale="10")
    describe(data, ["v1-1", "v1-2"], ["a", "b"])
    with pytest.raises(ValueError, match="no sweep of tpch-10/warm-session compared duckdb-metadata-cache 1.0"):
        publish.collect(data)


def test_a_tuned_engine_needs_its_defaults_and_a_review(data: Path):
    describe(data, ["v2-1", "v2-2"])
    with pytest.raises(ValueError, match="has the defaults, duckdb"):
        publish.collect(data)
    describe(data, show=(CACHED, "duckdb"))
    with pytest.raises(ValueError, match="one row for each engine"):
        publish.collect(data)
    describe(data)
    (data / "review.md").write_text("\n")
    with pytest.raises(ValueError, match="review.md is empty"):
        publish.collect(data)


def test_pages_are_written_from_the_summary_and_checked(data: Path, tmp_path: Path):
    summary, page = publish.collect(data), tmp_path / "page.md"
    call = f"time tpch-100/epyc-7763/warm-session/v1 64 {CACHED}"
    page.write_text(f"It takes <!-- benchmarks: {call} -->9 s<!-- /benchmarks -->.\n\n"
                    "<!-- benchmarks: queries tpch-100/epyc-7763/warm-session 64 --><!-- /benchmarks -->\nEnd.\n")
    assert publish.update([page], summary, write=False) == [page]
    assert publish.update([page], summary, write=True) == [page]
    text = page.read_text()
    assert f"It takes <!-- benchmarks: {call} -->3.33 s<!-- /benchmarks -->.\n" in text
    assert "it.\n\n| Query | DuckDB (v1) | DuckDB (v2) | Quixote SQL (v1) | Quixote SQL (v2) |\n" in text
    assert text.endswith("\n\n<!-- /benchmarks -->\nEnd.\n")
    assert publish.update([page], summary, write=False) == []


@pytest.mark.parametrize("broken", [
    "<!-- benchmarks: sources -->9 s<!-- /benchmark -->",
    "<!-- benchmarks: sources -->\nKeep this.\n<!-- benchmarks: sources --><!-- /benchmarks -->",
    "<!-- benchmark: sources --><!-- /benchmarks -->",
])
def test_a_marker_without_its_partner_is_an_error(data: Path, tmp_path: Path, broken: str):
    page = tmp_path / "page.md"
    page.write_text(broken)
    with pytest.raises(ValueError, match="no partner"):
        publish.update([page], publish.collect(data), write=True)
    assert page.read_text() == broken


CHARTS = "".join(f"""
[[chart]]
name = "{kind}"
kind = "{kind}"
title = "TPC-H & more"
at = [["tpch-100/epyc-7763/warm-session", 64]]
engines = ["duckdb-metadata-cache", "quixote-sql-open"]
""" for kind in ("totals", "scaling", "queries"))
SVG = "{http://www.w3.org/2000/svg}"


def _texts(svg: str) -> list[str]:
    return [node.text for node in ET.fromstring(svg).iter(f"{SVG}text")]


def _bars(svg: str, engine: str, mode: str = "light") -> list[float]:
    """Lengths of the horizontal bars in an engine's color."""
    paths = [node.get("d") for node in ET.fromstring(svg).iter(f"{SVG}path") if node.get("fill") == draw.COLORS[engine][mode]]
    return [float(end) + 4 - float(start) for start, end in (re.match(r"M([\d.]+) [\d.]+H([\d.]+)a", d).groups() for d in paths)]


def test_charts_show_every_engine_and_file_set_of_the_summary(data: Path):
    describe(data, extra=CHARTS)
    charts = publish.charts_of(publish.collect(data))
    assert sorted(charts) == [f"{name}-{mode}.svg" for name in ("queries", "scaling", "totals") for mode in ("dark", "light")]
    totals = _texts(charts["totals-light.svg"])
    assert "Warm session: TPC-H & more" in totals and "AMD EPYC 7763, 64 threads" in totals
    rows = [text for text in totals if text in ("DuckDB", "Quixote SQL", "v1", "v2") or text.startswith(("3.33", "1.98", "2.22", "2.20"))]
    assert rows == ["DuckDB", "v1", "3.33 s", "v2", "1.98 s", "Quixote SQL", "v1", "2.22 s", "v2", "2.20 s"]
    (long, short), (ours, _) = _bars(charts["totals-light.svg"], "DuckDB"), _bars(charts["totals-light.svg"], "Quixote SQL")
    assert (short / long, ours / long) == (pytest.approx(1.98 / 3.333, abs=0.002), pytest.approx(2.222 / 3.333, abs=0.002))
    assert {"DuckDB (v1)", "DuckDB (v2)", "Q01", "Q22"} <= set(_texts(charts["queries-light.svg"]))


def test_a_chart_needs_a_reason_for_an_engine_it_leaves_out(data: Path):
    describe(data, extra=CHARTS, show=(CACHED, OPENED, "chdb"))
    with pytest.raises(ValueError, match="chdb has no result at 64 threads"):
        publish.charts_of(publish.collect(data))


def test_both_axes_of_the_scaling_chart_are_logarithmic():
    svg = draw.scaling("Title", "Subtitle", "Note", [("DuckDB", "v1", {4: 80.0, 8: 40.0, 16: 20.0, 18: 20.0 * 16 / 18})], "light")
    line = next(node.get("d") for node in ET.fromstring(svg).iter(f"{SVG}path") if node.get("fill") == "none")
    points = [tuple(map(float, point.split())) for point in line[1:].split("L")]
    slopes = [(b[1] - a[1]) / (b[0] - a[0]) for a, b in zip(points, points[1:])]
    # Perfect scaling is a straight line, whatever the thread counts are.
    assert slopes == pytest.approx([slopes[0]] * 3, rel=0.02) and slopes[0] > 0


def test_charts_tell_engines_apart_and_refuse_what_does_not_fit():
    assert len({tuple(c.values()) for c in draw.COLORS.values()}) == len(set(draw.SHAPES.values())) == len(draw.COLORS)
    names = [f"Q{n:02d}" for n in range(43)]
    with pytest.raises(ValueError, match="too many columns"):
        draw.queries("ClickBench", "", "", [(e, f, dict.fromkeys(names, 5.0)) for e in ("DuckDB", "Quixote SQL") for f in ("v1", "v2")], "light")
    rows = [(engine, "v1", {8: 20.0, 64: 5.0}) for engine in draw.COLORS]
    svg = ET.fromstring(draw.scaling("Title", "Subtitle", "word " * 60, rows, "dark"))
    texts = [(float(node.get("x")), float(node.get("y")), node.text) for node in svg.iter(f"{SVG}text")]
    assert {text for _, _, text in texts} >= set(draw.COLORS)
    assert all(x + 5 * len(text) < draw.WIDTH and y < float(svg.get("height")) for x, y, text in texts)


def test_check_fails_until_write_has_run(data: Path, tmp_path: Path, monkeypatch, capsys):
    describe(data, extra=CHARTS)
    page = tmp_path / "page.md"
    page.write_text(f"<!-- benchmarks: time tpch-100/epyc-7763/warm-session/v1 64 {CACHED} --><!-- /benchmarks -->\n")
    for name, value in (("ROOT", tmp_path), ("ASSETS", tmp_path), ("SUMMARY", tmp_path / "summary.json"), ("PAGES", [page])):
        monkeypatch.setattr(publish, name, value)

    def run(*command: str) -> int:
        monkeypatch.setattr(sys, "argv", ["publish_benchmarks.py", *command])
        try:
            publish.main()
        except SystemExit as error:
            return error.code
        return 0

    with pytest.raises(ValueError, match="summary.json is missing"):
        run("check")
    assert (run("collect", str(data)), run("check"), run("write"), run("check")) == (0, 1, 0, 0)
    (tmp_path / "totals-dark.svg").write_text("edited")
    capsys.readouterr()
    assert run("check") == 1
    assert capsys.readouterr().out == "Differs from the summary: totals-dark.svg\n"
