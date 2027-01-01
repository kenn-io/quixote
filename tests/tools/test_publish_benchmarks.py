"""Published benchmark numbers come from one checked, complete set, and pages cannot drift from them."""
from __future__ import annotations

import dataclasses
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
import draw_benchmarks as draw
import publish_benchmarks as publish
from benchmarks import whole_set
from benchmarks.conditions import FIRST_RUN, WARM_SESSION, result_name
from benchmarks.engines import CONFIGURATIONS, has_client

CACHED, NEXT, OPENED, RELEASE = "duckdb-metadata-cache", "duckdb-dev-metadata-cache", "quixote-sql-open", "quixote-sql-open@0.5.1"
WARM, FIRST = "tpch-100/epyc-7763/warm-session", "tpch-100/epyc-7763/first-run"
MAIN, BASELINE = "a" * 40, "b" * 40  # The commits of the two checkouts.
HOST = {"platform": "Linux-7", "machine": "x86_64", "cpu_model": "AMD EPYC 7763 64-Core Processor", "visible_cpus": 256}
SMALL = whole_set.Machine("epyc-7763", "AMD EPYC 7763", (64, 8), ("tpch-100", "clickbench"), 0.5)
# Milliseconds of every query in a warm session at 64 threads.
TIMES = {"duckdb": 200.0, CACHED: 150.0, "duckdb-dev": 210.0, NEXT: 160.0, OPENED: 100.0, "quixote": 90.0}


def write_suite(directory: Path, runs: dict[tuple[str, int], float | list[float]], *, clickbench: bool = False, clients: dict | None = None,
                options: dict | None = None, condition: str | None = WARM_SESSION, first_core: int = 0, other_cpus: float = 0.01,
                turns: list[float] | None = None, version: str = "1.0", timed_runs: int = 3,
                temporary: str = "ext4", commit: str = MAIN, **changes) -> None:
    """One suite in which every query of a run takes the given time, or the given samples."""
    directory.mkdir(parents=True, exist_ok=True)
    records, named = [], {"condition": condition} if condition else {}
    for (engine, threads), ms in runs.items():
        samples = ms if isinstance(ms, list) else [ms] * timed_runs
        middle = sorted(samples)[len(samples) // 2]
        queries = [{"query": f"Q{n:02d}", "status": "pass", "median_ms": middle, "samples_ms": samples,
                    **({"peak_working_bytes": 300 << 20} if engine == OPENED else {}),
                    # Ten seconds each, during which other programs used that many CPUs.
                    **({} if turns == [] else {"turn": {"wall_s": 10.0, "cpu_s": 9.0, "other_cpu_s": 10 * (turns[n] if turns and n < len(turns) else 0.0)}}),
                    **({"register_ms": [ms / 10 for ms in samples]} if condition == FIRST_RUN else {})}
                   for n in (range(43) if clickbench else range(1, 23))]
        # Real results differ in every time. These differ in where they are.
        raw = json.dumps({**named, "written_to": "/".join(directory.parts[-4:]), "engine": engine, "version": CONFIGURATIONS[engine].version or version if engine in CONFIGURATIONS else version, "threads": threads, "runs": timed_runs, "queries": queries,
                          "total_median_ms": len(queries) * middle,
                          "settings": {"options": CONFIGURATIONS[engine].options if engine in CONFIGURATIONS and options is None else options}}).encode()
        name = result_name(engine, threads, condition) if condition else f"{engine}-{threads}t.json"
        (directory / name).write_bytes(raw)
        cpus = list(range(first_core, first_core + threads))
        records.append({"engine": engine, "threads": threads, "status": "ok", "result": name, "sha256": hashlib.sha256(raw).hexdigest(),
                        "host_env" if clickbench else "environment": {"temporary_file_system": temporary},
                        **({"pinned_cpus": cpus, "other_busy_cpus": other_cpus} if clickbench else
                           {"cpus": cpus, "other_cpu_s": other_cpus * 10, "wall_s": 10.0})})
    checks = {engine: {"ok": True, "version": "1.0", "threads": 64, "script_ms": 3300.0, "client_ms": 3000.0,
                       **({"explained": "Its client has another allocator."} if engine.startswith("datafusion") else {})}
              for engine, _ in runs if has_client(engine) and condition == WARM_SESSION}
    reads = {engine: {"threads": 64, "most_footers": {"count": 2 if engine == "duckdb" else 1, "query": "Q21", "file": "x"}}
             for engine, _ in runs if engine.startswith(("duckdb", "quixote"))}
    suite = {**named, "source": {"commit": commit, "dirty": False}, "host": HOST, "dataset_sha256": "a" * 64, "manifest_sha256": "1" * 64,
             "timed_runs": timed_runs, "pin": "physical", "numa_node": 0, "io_threads": "default", "memory_limit": "default", "runs": records,
             "client_checks": checks if clients is None else clients, "file_reads": reads,
             **({"benchmark": "clickbench"} if clickbench else {"data_scale": "100"}), **changes}
    (directory / "suite.json").write_text(json.dumps(suite))


V2 = {"dataset_sha256": "b" * 64, "rewrite": {"parquet_version": "V2", "writer": "duckdb", "source_manifest_sha256": "1" * 64}}


def write_set(data: Path, name: str = "set") -> None:
    """A complete set from one small machine. DuckDB gets faster with the v2 files, and nothing else does."""
    for number in (1, 2, 3):
        suites: dict[Path, tuple[whole_set.Cell, dict]] = {}
        for cell in whole_set.cells(SMALL):
            if number <= cell.rounds:
                ms = TIMES.get(cell.engine, 120.0) * (1, 1.02, 1.01)[number - 1] * (1 if cell.threads == 64 else 6)
                ms *= (2 if cell.condition == FIRST_RUN else 1) * (0.6 if cell.files == "v2" and cell.engine.startswith("duckdb") else 1)
                suites.setdefault(whole_set.directory(data / name, cell, number), (cell, {}))[1][cell.engine, cell.threads] = ms * (1.1 if cell.part == whole_set.RELEASE else 1)
        for directory, (cell, runs) in suites.items():
            write_suite(directory, runs, clickbench=cell.data == "clickbench", condition=cell.condition,
                        commit=BASELINE if cell.part == whole_set.RELEASE else MAIN, **(V2 if cell.files == "v2" else {}))


@pytest.fixture(scope="module")
def whole(tmp_path_factory) -> Path:
    data = tmp_path_factory.mktemp("data")
    write_set(data)
    (data / "review.md").write_text("What would each engine's authors suggest?")
    return data


@pytest.fixture
def data(whole: Path, tmp_path: Path, monkeypatch) -> Path:
    """A benchmark-data checkout that may be published."""
    monkeypatch.setattr(publish, "MACHINES", {("AMD EPYC 7763 64-Core Processor", 256): SMALL})
    monkeypatch.setattr(publish, "same_engine", lambda commit, other: commit == {"v0.5.1": BASELINE}.get(other, other))
    copy = tmp_path / "data"
    shutil.copytree(whole, copy)
    describe(copy)
    return copy


def describe(data: Path, *more: str, extra: str = "") -> None:
    (data / "published.toml").write_text(f'review = "review.md"\nmain = "{MAIN}"\nrelease = "0.5.1"\nrounds = {json.dumps(["set", *more])}\n' + extra)


def round_of(data: Path, condition: str = WARM_SESSION, name: str = "tpch-100-v1", number: int = 1, part: str = "others") -> Path:
    return data / "set" / condition / name / f"{part}-round-{number}"


def change(directory: Path, edit) -> None:
    suite = json.loads((directory / "suite.json").read_text())
    edit(suite)
    (directory / "suite.json").write_text(json.dumps(suite))


def test_totals_are_medians_over_the_runs_of_all_rounds(data: Path):
    write_suite(data / "more", {(CACHED, 64): [100.0, 160.0, 190.0]})
    describe(data, "more")
    cell = publish.collect(data)["tables"][f"{WARM}/v1"]["engines"][CACHED]["threads"]["64"]
    # Of 3 x 150, 3 x 153, 3 x 151.5, 100, 160 and 190 ms for each of 22 queries.
    assert (cell["queries_ms"]["Q01"], cell["rounds_s"], cell["total_s"]) == (151.5, [3.3, 3.366, 3.333, 3.52], 3.333)


def test_a_table_has_a_row_for_each_engine_and_for_the_files_that_change_it(data: Path):
    table = publish.render(f"threads {WARM}", publish.collect(data))
    assert table == """\
**Warm session**, TPC-H SF 100, AMD EPYC 7763. Each query has run once before we time it. ClickHouse local starts a process for each query here too, and runs the query once untimed in it.

| Engine | Files | 64 threads | 8 threads |
| --- | --- | ---: | ---: |
| Quixote SQL main (aaaaaaaa) | v1 | 2.22 s | 13.33 s |
| Quixote SQL 0.5.1 | v1 | 2.44 s | 14.66 s |
| Quixote plans main (aaaaaaaa) | v1 | 2.00 s | 12.00 s |
| Quixote plans 0.5.1 | v1 | 2.20 s | 13.20 s |
| DuckDB 1.0 | v1 | 3.33 s | 20.00 s |
| DuckDB 1.0 | v2 | 2.00 s | 12.00 s |
| DuckDB development build 2.1.0.dev2612211253 | v1 | 3.56 s | 21.33 s |
| DuckDB development build 2.1.0.dev2612211253 | v2 | 2.13 s | 12.80 s |
| ClickHouse local 1.0 | v1 | 2.67 s | 16.00 s |
| chDB 1.0 | v1 | 2.67 s | 16.00 s |
| DataFusion 1.0 | v1 | 2.67 s | 16.00 s |
| Polars plans 1.0 | v1 | 2.67 s | 16.00 s |

No row for `v2`, because it changes the total by no more than the rounds differ: Quixote SQL, Quixote SQL 0.5.1, Quixote plans, Quixote plans 0.5.1, ClickHouse local, chDB, DataFusion, Polars plans."""


def test_a_page_can_show_one_version_of_quixote(data: Path):
    for suite in (data / "set").glob("*/*/release-round-*"):
        shutil.move(suite, data / "before" / suite.relative_to(data / "set"))
    # The third round is from a later commit, which a control found to be as fast.
    later = "c" * 40
    change(round_of(data, part="main", number=3), lambda suite: suite["source"].update(commit=later))
    toml = (data / "published.toml").read_text().replace('release = "0.5.1"\n', "")
    (data / "published.toml").write_text(toml)
    with pytest.raises(ValueError, match=f"ran from {later}"):
        publish.collect(data)
    (data / "published.toml").write_text(f'also = ["{later}"]\n' + toml)
    summary = publish.collect(data)
    table = publish.render(f"threads {WARM}", summary)
    assert "| Quixote SQL main (aaaaaaaa) | v1 | 2.22 s | 13.33 s |\n| Quixote plans main (aaaaaaaa) | v1 | 2.00 s | 12.00 s |" in table
    assert "0.5.1" not in table + publish.render(f"settings {WARM}/v1 64", summary) + publish.render("reads tpch-100", summary)
    assert [commit[2:10] for commit in publish.render("commit", summary).split(" and ")] == ["aaaaaaaa", "cccccccc"]


def test_the_released_version_does_not_pass_for_the_development_build(data: Path):
    for threads in (64, 8):
        path = round_of(data, number=2) / result_name(NEXT, threads, WARM_SESSION)
        raw = json.dumps({**json.loads(path.read_text()), "version": "2.0.1"}).encode()
        path.write_bytes(raw)
        change(path.parent, lambda suite: [run.update(sha256=hashlib.sha256(raw).hexdigest()) for run in suite["runs"] if run["result"] == path.name])
    with pytest.raises(ValueError, match=f"{NEXT} 2.0.1 ran with other settings than benchmarks/engines.py has, or in another version"):
        publish.collect(data)


def test_a_table_names_the_queries_at_which_another_engine_is_faster(data: Path):
    summary = publish.collect(data)
    summary["tables"][f"{WARM}/v1"]["engines"]["polars"]["threads"]["64"]["queries_ms"].update(Q02=50.0, Q17=60.0)
    summary["tables"][f"{WARM}/v2"]["engines"]["chdb"]["threads"]["64"]["queries_ms"].update(Q14=50.0)
    # With the v2 files DuckDB takes 91 ms, and Quixote SQL 101 ms. The plans of Quixote are faster than both and do not count.
    duckdb = ", ".join(f"Q{n:02d}" for n in range(1, 23) if n != 14)
    assert publish.render(f"fastest {WARM} 64", summary).splitlines()[2:] == [
        "| Fastest engine | `v1` files | `v2` files |", "| --- | --- | --- |", "| Quixote SQL | 20, all others | 0 |",
        f"| DuckDB | 0 | 21: {duckdb} |", "| Polars plans | 2: Q02, Q17 | 0 |", "| chDB | 0 | 1: Q14 |"]
    assert [publish.render(f"wins {WARM}/{files} 64 {engine}", summary) for files, engine in (("v1", "polars"), ("v2", "polars"), ("v2", CACHED))] == ["2", "0", "21"]
    with pytest.raises(ValueError, match="no result for acero"):
        publish.render(f"fastest {WARM} 64 acero", summary)


def test_a_released_commit_has_the_name_of_its_version(data: Path):
    describe(data, extra='version = "0.6.0"\n' + CHARTS)
    summary = publish.collect(data)
    table = publish.render(f"threads {WARM}", summary)
    assert "| Quixote SQL 0.6.0 | v1 | 2.22 s |" in table and "| Quixote SQL 0.5.1 | v1 | 2.44 s |" in table and "main" not in table
    assert "Quixote SQL 0.6.0, " in " ".join(_texts(publish.charts_of(summary)["totals-light.svg"]))
    # The page still says once what was measured.
    assert publish.render("commit", summary) == f"[`aaaaaaaa`](https://github.com/kenn-io/quixote/commit/{MAIN})"


def test_every_table_and_chart_names_its_condition_and_shows_no_other(data: Path):
    describe(data, extra=CHARTS + CHARTS.replace("warm-session", "first-run").replace('name = "', 'name = "first-'))
    summary = publish.collect(data)
    first, warm = (publish.render(f"threads {place}", summary) for place in (FIRST, WARM))
    assert first.startswith("**First run**, TPC-H SF 100, AMD EPYC 7763. Each query runs in a new process. The time includes registering its tables.\n")
    assert "| DuckDB 1.0 | v1 | 6.67 s |" in first and "3.33 s" not in first
    assert warm.startswith("**Warm session**") and "| DuckDB 1.0 | v1 | 3.33 s |" in warm and "6.67 s" not in warm
    assert "| DuckDB 1.0 | v1 | 6.67 s | 0.67 s |" in publish.render(f"registering {FIRST} 64", summary)
    drawn = publish.charts_of(summary)
    assert "First run: TPC-H & more" in _texts(drawn["first-totals-light.svg"])
    assert "Warm session: TPC-H & more" in _texts(drawn["scaling-dark.svg"])


def test_a_table_or_chart_without_one_condition_is_refused(data: Path):
    describe(data, extra=CHARTS)
    summary = publish.collect(data)
    for call in ("threads tpch-100/epyc-7763", "queries tpch-100/epyc-7763 64", f"queries {WARM} 64", f"registering {WARM} 64"):
        with pytest.raises(ValueError):
            publish.render(call, summary)
    summary["charts"][0]["at"].append([FIRST, 64])
    with pytest.raises(ValueError, match="cannot show both conditions"):
        publish.charts_of(summary)


def test_other_markers(data: Path):
    summary, table = publish.collect(data), f"{WARM}/v1"
    assert publish.render(f"time clickbench/epyc-7763/warm-session/v1 64 {CACHED}", summary) == "6.51 s"
    assert publish.render(f"peak {table} 64 {OPENED}", summary) == "300 MiB"
    assert publish.render(f"spread {WARM}", summary) == "2%"
    settings = publish.render(f"settings {table} 64", summary)
    assert "| DuckDB 1.0 | default settings | nothing | 4.44 s |" in settings
    assert re.search(r"\| DuckDB 1.0 \| \[parquet_metadata_cache = true\]\(https://duckdb.org/\S+\) \| footers \| 3.33 s \|", settings)
    assert "| Quixote SQL 0.5.1 | opened scans | footers | 2.44 s |" in settings
    assert "| DataFusion 1.0 | default settings | up to 50 MB of footers, and statistics | 2.64 s* |" in settings and "\\* One round." in settings
    clients = publish.render("clients", summary)
    assert "| DuckDB 1.0 (parquet_metadata_cache = true) | TPC-H SF 100 | AMD EPYC 7763 | 3.30 s | 3.00 s | +10.0% |" in clients
    assert clients.endswith("DataFusion, TPC-H: Its client has another allocator.")
    reads = publish.render("reads tpch-100", summary)
    assert "| DuckDB, default settings | 2 (Q21) | 2 (Q21) |" in reads and "| DuckDB, parquet_metadata_cache = true | 1 | 1 |" in reads
    assert publish.render("sources", summary) == f"- [`set`]({publish.BRANCH}/set)\n- [Review of the settings]({publish.BRANCH.replace('tree', 'blob')}/review.md)"
    # DuckDB is the only engine here that takes another time with the other files. All have a column in both tables.
    for files, row in (("v1", "| Q00 | 101 ms | 111 ms | 152 ms | 162 ms | 121 ms | 121 ms | 121 ms |"), ("v2", "| Q00 | 101 ms | 111 ms | 91 ms | 97 ms | 121 ms | 121 ms | 121 ms |")):
        queries = publish.render(f"queries clickbench/epyc-7763/warm-session/{files} 64", summary)
        assert row in queries and f"`{files}` files" in queries, queries
    for wrong in (f"threads {WARM.replace('100', '10')}", "guess", f"_rows {WARM}", f"peak {table} 64 {CACHED}", f"time {table} 4 {CACHED}"):
        with pytest.raises(ValueError):
            publish.render(wrong, summary)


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
    if expected[0] == "about as long as":
        with pytest.raises(ValueError, match="use the marker `ratio`"):
            publish.render("factor t 64 a b", summary)
    else:
        assert publish.render("factor t 64 a b", summary) == expected[0].split()[0]


def test_whatever_is_missing_makes_a_set_incomplete(data: Path):
    shutil.rmtree(round_of(data, FIRST_RUN, "clickbench-v2", 3))
    shutil.rmtree(round_of(data, part="release", number=2))
    write_suite(data / "slow", {("polars", 8): 800.0})
    change(round_of(data, name="clickbench-v1"), lambda suite: suite["client_checks"].pop(CACHED))
    describe(data, "slow")
    with pytest.raises(ValueError, match="The set is not complete") as error:
        publish.collect(data)
    lacking = str(error.value).splitlines()[1:]
    assert sorted(lacking) == sorted([
        *(f"epyc-7763: clickbench v2 first-run: {engine} at 64 threads has 2 of 3 rounds"
          for engine in (CACHED, NEXT, "clickhouse-local", "chdb", "datafusion-pushdown", "duckdb")),
        *(f"epyc-7763: tpch-100 v1 warm-session: {engine} (release) at 64 threads has 2 of 3 rounds" for engine in (OPENED, "quixote", "quixote-sql")),
        *(f"epyc-7763: tpch-100 v1 warm-session: {engine} (release) at 8 threads has 1 of 2 rounds" for engine in (OPENED, "quixote")),
        # DuckDB has another round of its client on ClickBench. Polars has three rounds at 8 threads, as rounds that disagree need.
    ])


def test_short_rounds_agree_by_their_measured_times(data: Path):
    # 4.95% apart. In whole milliseconds it would be 5.2%, and the page would ask for a round that whole_set.py does not measure.
    for number, total_ms in enumerate((231.495, 242.954, 238.298), 1):
        directory = round_of(data, number=number)
        path = directory / result_name("polars", 64, WARM_SESSION)
        report = json.loads(path.read_text())
        for query in report["queries"]:
            query.update(median_ms=total_ms / 22, samples_ms=[total_ms / 22] * 3)
        path.write_text(json.dumps({**report, "total_median_ms": total_ms}))
        change(directory, lambda suite: next(r for r in suite["runs"] if r["result"] == path.name).update(sha256=hashlib.sha256(path.read_bytes()).hexdigest()))
    assert publish.collect(data)["tables"][f"{WARM}/v1"]["engines"]["polars"]["threads"]["64"]["total_s"] == 0.238


@pytest.mark.parametrize("name", ["DuckDB", "DuckDB development build"])
def test_the_name_of_an_engine_ends_before_the_files_of_its_bar(name: str):
    drawn = draw.totals("Title", "Subtitle", "Footer", [("Machine", [(name, "v1", 2.0), (name, "v2", 1.0)])], "light")
    place = lambda text: float(re.search(rf'<text x="([\d.]+)"[^>]*>{text}</text>', drawn)[1])
    # A letter of this font is about half as wide as it is high. The files are written up to their place, and the bar begins after it.
    assert place(name) + 0.52 * 12 * len(name) < place("v1") - 14 < float(re.search(r'<path d="M([\d.]+)', drawn.split(">v1<")[1])[1])


def test_an_engine_can_be_left_out_of_the_tables_and_still_has_to_be_complete(data: Path):
    toml = (data / "published.toml").read_text()
    (data / "published.toml").write_text('not_in_tables = ["chdb"]\n' + toml)
    # So that it would win a query, if it counted.
    summary = publish.collect(data)
    for table in summary["tables"].values():
        table["engines"]["chdb"]["threads"]["64"]["queries_ms"]["Q03"] = 0.1
    summary["charts"] = [{"name": kind, "kind": kind, "title": "TPC-H", "at": [[WARM, 64]]} for kind in ("totals", "scaling")]
    pages = [publish.render(call, summary) for call in (f"threads {WARM}", f"fastest {WARM} 64", f"queries {WARM}/v1 64", f"settings {WARM}/v1 64", "clients")]
    assert not [text for text in (*pages, *publish.charts_of(summary).values()) if "chDB" in text]
    # A sentence can still have its time.
    assert publish.render(f"time {WARM}/v1 64 chdb", summary) == "2.67 s"
    shutil.rmtree(round_of(data, number=2))
    with pytest.raises(ValueError, match="chdb at 64 threads has 2 of 3 rounds"):
        publish.collect(data)


def test_a_set_can_lack_an_engine_that_only_a_text_names(data: Path):
    toml = (data / "published.toml").read_text()
    for path in (data / "set").rglob("suite.json"):
        change(path.parent, lambda suite: suite.update(runs=[run for run in suite["runs"] if run["engine"] != "chdb"]))
        for result in path.parent.glob("chdb-*.json"):
            result.unlink()
    with pytest.raises(ValueError, match="chdb at 64 threads has 0 of 3 rounds"):
        publish.collect(data)
    (data / "published.toml").write_text('not_in_tables = ["chdb"]\n' + toml)
    summary = publish.collect(data)
    assert "chDB" not in publish.render(f"threads {WARM}", summary)
    with pytest.raises(ValueError, match="there is no result for chdb"):
        publish.render(f"time {WARM}/v1 64 chdb", summary)
    # An engine of the last release counts by itself: one round of it is not enough, also if main has none.
    (data / "published.toml").write_text('not_in_tables = ["chdb", "quixote"]\n' + toml)
    for path in (data / "set").rglob("suite.json"):
        if path.parent.name != "release-round-1":
            change(path.parent, lambda suite: suite.update(runs=[run for run in suite["runs"] if run["engine"] != "quixote"]))
            for result in path.parent.glob("quixote-[0-9]*.json"):
                result.unlink()
    with pytest.raises(ValueError, match=r"quixote \(release\) at 64 threads has 1 of 3 rounds"):
        publish.collect(data)


def test_a_page_can_begin_with_some_of_the_machines(data: Path, monkeypatch):
    mini = whole_set.Machine("ryzen-ai-9-hx-370", "AMD Ryzen AI 9 HX 370", (12,), ("tpch-100",), 0.5)
    monkeypatch.setattr(publish, "MACHINES", {**publish.MACHINES, ("mini", 24): mini})
    with pytest.raises(ValueError, match="ryzen-ai-9-hx-370: tpch-100 v1 warm-session: polars at 12 threads has 0 of 3 rounds"):
        publish.collect(data)
    describe(data, extra='machines = ["epyc-7763"]\n')
    summary = publish.collect(data)
    assert {table.split("/")[1] for table in summary["tables"]} == {"epyc-7763"}
    # The page has to say so.
    assert publish.render("not_ready", summary) == "Not here yet, because their results are not complete: AMD Ryzen AI 9 HX 370."
    page = data / "page.md"
    page.write_text(f"<!-- benchmarks: threads {WARM} --><!-- /benchmarks -->")
    for write in (True, False):
        with pytest.raises(ValueError, match="no page has the marker not_ready.*AMD Ryzen AI 9 HX 370"):
            publish.update([page], summary, write=write)
    page.write_text(page.read_text() + "\n<!-- benchmarks: not_ready --><!-- /benchmarks -->")
    assert publish.update([page], summary, write=True) == [page] and "Not here yet" in page.read_text()
    # The machines that it names have to be complete all the same.
    shutil.rmtree(round_of(data, number=3))
    with pytest.raises(ValueError, match="epyc-7763: tpch-100 v1 warm-session: polars at 64 threads has 2 of 3 rounds"):
        publish.collect(data)


def test_a_page_can_begin_with_the_highest_thread_count(data: Path):
    later = '[[later]]\nmachine = "epyc-7763"\nthreads = [8]\n'
    describe(data, extra=later)
    with pytest.raises(ValueError, match="a \\[\\[later\\]\\] for epyc-7763, but results at 8 threads are there"):
        publish.collect(data)
    for path in (data / "set").rglob("suite.json"):
        change(path.parent, lambda suite: suite.update(runs=[run for run in suite["runs"] if run["threads"] != 8]))
        for result in path.parent.glob("*-8t-*.json"):
            result.unlink()
    summary = publish.collect(data)
    assert "| Engine | Files | 64 threads |\n" in publish.render(f"threads {WARM}", summary)
    assert publish.render("not_ready", summary) == "Not here yet, because their results are not complete: AMD EPYC 7763 with 8 threads."
    # Without the entry they are missing, and one for all thread counts would hide a machine.
    describe(data)
    with pytest.raises(ValueError, match="at 8 threads has 0 of 2 rounds"):
        publish.collect(data)
    describe(data, extra=later.replace("[8]", "[64, 8]"))
    with pytest.raises(ValueError, match="results at 64 threads are there"):
        publish.collect(data)
    describe(data, extra=later.replace("[8]", "[7]"))
    with pytest.raises(ValueError, match="has to name some thread counts of a machine of this set"):
        publish.collect(data)


def test_a_machine_can_keep_its_results_of_the_set_before_and_everything_says_so(data: Path, monkeypatch):
    laptop, before = whole_set.Machine("m5max", "Apple M5 Max", (18,), ("tpch-100",), 0.5), "c" * 40
    monkeypatch.setattr(publish, "MACHINES", {**publish.MACHINES, ("arm", 18): laptop})
    monkeypatch.setattr(publish, "same_engine", lambda commit, other: commit == {"v0.5.1": BASELINE}.get(other, other))
    for cell in whole_set.cells(laptop):
        if cell.part != whole_set.RELEASE:
            for number in range(1, cell.rounds + 1):
                write_suite(whole_set.directory(data / "old" / cell.engine, cell, number), {(cell.engine, 18): 100.0 + number}, condition=cell.condition, commit=before,
                            version="1.0" if has_client(cell.engine) else "0.9", clients={}, host={**HOST, "cpu_model": "arm", "visible_cpus": 18}, **(V2 if cell.files == "v2" else {}))
    current = (data / "published.toml").read_text().replace('release = "0.5.1"\n', 'version = "0.7.0"\n').replace('["set"]', '["set/warm-session", "set/first-run", "old"]')
    for release in (data / "set").glob("*/*/release-round-*"):
        shutil.rmtree(release)
    (data / "published.toml").write_text(current)
    # Without a word about it, the other commit is a mistake.
    with pytest.raises(ValueError, match="No version changes within a set"):
        publish.collect(data)
    earlier = f'[[earlier]]\nmachine = "m5max"\nmain = "{before}"\nversion = "0.6.0"\n'
    (data / "published.toml").write_text(current + earlier + 'data = ["clickbench"]\n')
    with pytest.raises(ValueError, match="No version changes within a set"):
        publish.collect(data)
    (data / "published.toml").write_text(current + earlier)
    summary, there = publish.collect(data), "tpch-100/m5max/warm-session"
    old, new = (publish.render(f"threads {place}", summary) for place in (there, WARM))
    assert "with Quixote 0.6.0." in old and "| Quixote SQL 0.6.0 | v1 |" in old and "| ClickHouse local 0.9 | v1 |" in old and "0.7.0" not in old
    assert "0.6.0" not in new and "| Quixote SQL 0.7.0 | v1 |" in new and "| ClickHouse local 1.0 | v1 |" in new
    assert publish.render("commit", summary) == "[`aaaaaaaa`](https://github.com/kenn-io/quixote/commit/" + MAIN + "), and [`cccccccc`](https://github.com/kenn-io/quixote/commit/" + before + ") for Apple M5 Max"
    # A chart with both names the versions of each.
    summary["charts"] = [{"name": "both", "kind": "against", "title": "T", "subtitle": "S", "engines": [OPENED, "clickhouse-local"], "files": "v1", "at": [[WARM, 64], [there, 18]]}]
    summary["tables"][f"{there}/v1"]["engines"][OPENED]["threads"]["18"]["total_s"] = 1.0
    text = " ".join(_texts(publish.charts_of(summary)["both-light.svg"]))
    assert re.search(r"Medians of all runs\. Laptop, TPC-H SF 100: Quixote SQL 0\.6\.0, ClickHouse local 0\.9\. Server, TPC-H SF 100: Quixote SQL 0\.7\.0, ClickHouse local 1\.0\.", text)
    # One with a single set does not repeat where each version ran, also if that set is the earlier one.
    summary["charts"][0]["at"] = [[there, 18]]
    text = " ".join(_texts(publish.charts_of(summary)["both-light.svg"]))
    assert re.search(r"Medians of all runs\. Quixote SQL 0\.6\.0, ClickHouse local 0\.9\.", text)
    # An entry that fits nothing is a mistake too.
    (data / "published.toml").write_text(current.replace(', "old"', "") + 'machines = ["epyc-7763"]\n' + earlier)
    with pytest.raises(ValueError, match="an \\[\\[earlier\\]\\] for m5max, but none of its results are there"):
        publish.collect(data)


def test_the_first_runs_of_a_machine_can_be_older_than_its_warm_sessions(data: Path):
    before, first = "c" * 40, WARM.replace(WARM_SESSION, FIRST_RUN)
    # The new part compares two versions. The older one was the set of a single release.
    for release in (data / "set" / FIRST_RUN).glob("*/release-round-*"):
        shutil.rmtree(release)
    for path in (data / "set" / FIRST_RUN).rglob("suite.json"):
        change(path.parent, lambda suite: suite["source"].update(commit=before))
    # The new part has no chDB any more, and the older one still does.
    for path in (data / "set" / WARM_SESSION).rglob("suite.json"):
        change(path.parent, lambda suite: suite.update(runs=[run for run in suite["runs"] if run["engine"] != "chdb"]))
        for result in path.parent.glob("chdb-*.json"):
            result.unlink()
    toml = 'not_in_tables = ["chdb"]\n' + (data / "published.toml").read_text() + 'version = "0.7.0"\n'
    earlier = f'[[earlier]]\nmachine = "epyc-7763"\nmain = "{before}"\nversion = "0.6.0"\n'
    (data / "published.toml").write_text(toml + earlier + f'condition = "{FIRST_RUN}"\n')
    summary = publish.collect(data)
    old, new = (publish.render(f"threads {place}", summary) for place in (first, WARM))
    assert "with Quixote 0.6.0." in old and "| Quixote SQL 0.6.0 | v1 |" in old and "0.5.1" not in old
    assert "| Quixote SQL 0.7.0 | v1 |" in new and "| Quixote SQL 0.5.1 | v1 |" in new and "0.6.0" not in new
    assert f"/commit/{before}) for first runs on AMD EPYC 7763" in publish.render("commit", summary)
    # The older part has to be complete too.
    shutil.rmtree(round_of(data, FIRST_RUN, number=3))
    with pytest.raises(ValueError, match="tpch-100 v1 first-run: chdb at 64 threads has 2 of 3 rounds"):
        publish.collect(data)


def test_a_machine_that_is_not_ready_can_lend_its_comparisons_with_the_clients(data: Path, monkeypatch):
    # The second machine stands for a laptop, on which nobody can run the clients.
    monkeypatch.setattr(publish, "MACHINES", {("AMD EPYC 7763 64-Core Processor", 256): SMALL,
                                              ("lender", 24): dataclasses.replace(SMALL, name="ryzen-ai-9-hx-370")})
    for files in ("v1", "v2"):
        for number in (1, 2, 3):
            change(round_of(data, name=f"tpch-100-{files}", number=number), lambda suite: suite["client_checks"].pop(CACHED))
    write_suite(data / "lent", {(CACHED, 64): 700.0, ("polars", 64): 700.0}, host={**HOST, "cpu_model": "lender", "visible_cpus": 24})
    describe(data, extra='machines = ["epyc-7763"]\n')
    with pytest.raises(ValueError, match=f"nobody compared {CACHED} 1.0 with its own client on tpch-100"):
        publish.collect(data)
    describe(data, extra='machines = ["epyc-7763"]\ncomparisons = ["lent"]\n')
    summary = publish.collect(data)
    assert summary["clients"]["tpch-100"][CACHED]["1.0"] == [{"machine": "ryzen-ai-9-hx-370", "threads": 64, "script_ms": 3300.0, "client_ms": 3000.0}]
    # Its times stay out.
    assert {table.split("/")[1] for table in summary["tables"]} == {"epyc-7763"}
    write_suite(data / "nothing", {("polars", 64): 700.0}, host={**HOST, "cpu_model": "lender", "visible_cpus": 24})
    write_suite(data / "trial", {(CACHED, 64): 700.0}, host={**HOST, "cpu_model": "lender", "visible_cpus": 24}, timed_runs=1)
    for name, message in (("set/warm-session/tpch-100-v1/others-round-2", "belongs to the rounds"), ("nothing", "compares no engine"),
                          ("trial", "trial timed each query 1 times and not 3")):
        describe(data, extra=f'machines = ["epyc-7763"]\ncomparisons = ["{name}"]\n')
        with pytest.raises(ValueError, match=message):
            publish.collect(data)


def test_a_result_at_a_thread_count_that_the_set_no_longer_has_is_refused(data: Path):
    write_suite(data / "old", {("polars", 64): 120.0, ("polars", 16): 400.0, ("duckdb", 16): 500.0})
    describe(data, "old")
    with pytest.raises(ValueError, match="old has polars at 16 threads, duckdb at 16 threads. A set has 64, 8 threads on epyc-7763, so leave these results out"):
        publish.collect(data)


@pytest.mark.parametrize("machines, message", [
    ('["ryzen-ai-9-hx-370"]', "set/first-run/clickbench-v1/main-round-1 is from epyc-7763, which machines in published.toml does not name"),
    ('["epyc"]', "has to name some of epyc-7763, ryzen-ai-9-hx-370: ..epyc.."),
    ("[]", "has to name some of"),
])
def test_no_result_of_another_machine_is_there_or_forgotten(data: Path, monkeypatch, machines: str, message: str):
    monkeypatch.setattr(publish, "MACHINES", {**publish.MACHINES, ("mini", 24): dataclasses.replace(SMALL, name="ryzen-ai-9-hx-370")})
    describe(data, extra=f"machines = {machines}\n")
    with pytest.raises(ValueError, match=message):
        publish.collect(data)


@pytest.mark.parametrize("edit, message", [
    (lambda r: r["queries"].pop(), "exactly the 22 TPC-H queries"),
    (lambda r: r["queries"][3].update(status="fail"), "not all 22 queries passed"),
])
def test_a_missing_query_or_a_wrong_answer_is_refused(data: Path, edit, message: str):
    directory = round_of(data)
    path = directory / result_name("chdb", 64, WARM_SESSION)
    report = json.loads(path.read_text())
    edit(report)
    path.write_text(json.dumps(report))
    change(directory, lambda suite: next(r for r in suite["runs"] if r["result"] == path.name).update(sha256=hashlib.sha256(path.read_bytes()).hexdigest()))
    with pytest.raises(ValueError, match=message):
        publish.collect(data)


@pytest.mark.parametrize("suite, message", [
    ({"condition": None}, "does not say whether it is a first run or a warm session"),
    ({"dataset_sha256": "c" * 64}, "did not read the same files"),
    ({"timed_runs": 2}, "did not read the same files as often"),
    ({"runs": {(OPENED, 64): 100.0}, "memory_limit": "16 GiB"}, "with limits of ours"),
    ({"runs": {(OPENED, 64): 100.0}, "commit": "e" * 40}, "neither the release 0.5.1 nor main"),
    ({"pin": "none"}, "not bound to cores"),
    ({"options": {"older": "setting"}}, "other settings than benchmarks/engines.py"),
    ({"other_cpus": 6.0}, "other processes used"),
    ({"temporary": "tmpfs"}, "temporary files went into memory"),
    ({"first_core": 64}, "other cores at 64 threads"),
    ({"clients": {CACHED: {"ok": False, "version": "1.0", "threads": 64}}}, "slower than its own client"),
    ({"clients": {CACHED: {"ok": True, "version": "1.0", "threads": 64, "question": "why is the client so much slower?"}}}, "nobody has explained it"),
    ({"runs": {("chdb-fresh-plans", 64): 100.0}, "data_scale": "100", "dirty": True}, None),
])
def test_a_round_that_cannot_be_trusted_is_refused(data: Path, suite: dict, message: str | None):
    dirty = suite.pop("dirty", False) if "dirty" in suite else False
    write_suite(data / "new", **{"runs": {(CACHED, 64): 150.0}, **suite})
    if dirty:
        change(data / "new", lambda s: s["source"].update(dirty=True))
    describe(data, "new")
    with pytest.raises(ValueError, match=message or "clean, committed source tree"):
        publish.collect(data)


@pytest.mark.parametrize("host, others, quiet", [({}, 0.4, True), ({}, 0.6, False),
                                                  ({"cpu_model": "arm", "visible_cpus": 18}, 2.4, True), ({"cpu_model": "arm", "visible_cpus": 18}, 2.6, False)])
@pytest.mark.parametrize("clickbench", [False, True])
def test_each_machine_has_its_own_limit_for_other_programs(tmp_path: Path, clickbench: bool, host: dict, others: float, quiet: bool):
    write_suite(tmp_path, {(CACHED, 18): 100.0}, clickbench=clickbench, other_cpus=others, host={**HOST, **host})
    change(tmp_path, lambda suite: suite["runs"][0].update(watched="socket"))
    load = publish.charts.load_clickbench if clickbench else publish.charts.load_tpch
    if quiet:
        assert CACHED in load(tmp_path)["totals"]
    else:
        with pytest.raises(ValueError, match="CPUs of the socket"):
            load(tmp_path)


def test_v2_files_have_to_come_from_the_v1_files_beside_them(data: Path):
    for path in (data / "set").rglob("tpch-100-v2/*/suite.json"):
        change(path.parent, lambda suite: suite["rewrite"].update(source_manifest_sha256="2" * 64))
    with pytest.raises(ValueError, match="not made from the v1 files"):
        publish.collect(data)


def test_a_copied_result_is_no_other_round(data: Path):
    shutil.copytree(round_of(data), data / "copy")
    describe(data, "copy")
    with pytest.raises(ValueError, match=r"copy has a copy of \S+ from set/warm-session/tpch-100-v1/others-round-1"):
        publish.collect(data)


@pytest.mark.parametrize("clickbench", [False, True])
@pytest.mark.parametrize("status", ["disturbed", "timed_out"])
def test_a_run_without_a_result_stops_the_page_although_other_rounds_are_enough(data: Path, status: str, clickbench: bool):
    write_suite(data / "new", {(CACHED, 64): 150.5}, clickbench=clickbench)
    change(data / "new", lambda suite: suite["runs"].append({"engine": "chdb", "threads": 64, "status": status}))
    describe(data, "new")
    with pytest.raises(ValueError, match=rf"no result for chdb at 64 threads \({status}\); run the suite again"):
        publish.collect(data)


NO_MEMORY = "exit code 1: quixote.ResourceLimitError: query working memory limit exceeded (limit=6117495602 bytes) Query Q32 failed."
FAILURE = """
[[failure]]
data = "clickbench"
machine = "epyc-7763"
engine = "quixote-sql-open@0.5.1"
query = "Q32"
short = "out of memory"
error = "query working memory limit exceeded"
note = "It runs with a spill directory."
"""


def fail(data: Path, error: str = NO_MEMORY, rounds: str = "*", where: str = "*/clickbench-*", threads: tuple[int, ...] = (64, 8)) -> None:
    """The process of Quixote SQL 0.5.1 dies in every ClickBench suite, or in some, as the suites record it."""
    for hour, path in enumerate(sorted((data / "set").glob(f"{where}/release-round-{rounds}/suite.json"))):
        for report in (report for n in threads for report in path.parent.glob(f"{OPENED}-{n}t-*.json")):
            report.unlink()
        change(path.parent, lambda suite: [run.update(status="failed", error=error, result=None, started_utc=f"2026-12-04T{hour:02}:00:00Z")
                                           for run in suite["runs"] if run["engine"] == OPENED and run["threads"] in threads])


def fail_at_one_query(data: Path, edit=lambda report: None, rounds: str = "*", engine: str = OPENED, part: str = "release", benchmark: str = "clickbench",
                      query: str = "Q32", **recorded) -> None:
    """An engine fails at one query, and the suites keep the times of the others."""
    for hour, path in enumerate(sorted((data / "set").glob(f"*/{benchmark}-*/{part}-round-{rounds}/suite.json"))):
        kept = {}
        for result in path.parent.glob(f"{engine}-[0-9]*t-*.json"):
            report = json.loads(result.read_text())
            (failed,) = (q for q in report["queries"] if q["query"] == query)
            turn = failed["turn"]
            failed.clear()
            failed.update(query=query, status="fail", error="ResourceLimitError: query working memory limit exceeded", turn=turn)
            report["total_median_ms"] = None
            edit(report)
            raw = json.dumps(report).encode()
            result.unlink()
            (path.parent / f"{result.stem}.failed.json").write_bytes(raw)
            kept[report["threads"]] = {"report": f"{result.stem}.failed.json", "report_sha256": hashlib.sha256(raw).hexdigest()}
        change(path.parent, lambda suite: [run.update(status="failed", error=NO_MEMORY.replace("Q32", query), result=None, started_utc=f"2026-12-04T{hour:02}:00:00Z",
                                                      **kept[run["threads"]], **recorded)
                                           for run in suite["runs"] if run["engine"] == engine])


def test_the_other_queries_of_an_engine_that_fails_at_one_have_times(data: Path):
    fail_at_one_query(data)
    describe(data, extra=FAILURE)
    summary, place = publish.collect(data), "clickbench/epyc-7763/warm-session"
    table = publish.render(f"queries {place}/v1 64", summary).splitlines()
    assert "| Query | Quixote SQL | Quixote SQL 0.5.1 | DuckDB | DuckDB development build | ClickHouse local | chDB | DataFusion |" in table
    assert "| Q31 | 101 ms | 111 ms | 152 ms | 162 ms | 121 ms | 121 ms | 121 ms |" in table
    assert "| Q32 | 101 ms | failed: out of memory | 152 ms | 162 ms | 121 ms | 121 ms | 121 ms |" in table
    # 43 queries, and 42 that every engine ran.
    assert "| **Total** | 4.34 s | none | 6.51 s | 6.95 s | 5.21 s | 5.21 s | 5.21 s |" in table
    assert "| **Total without Q32** | 4.24 s | 4.67 s | 6.36 s | 6.79 s | 5.09 s | 5.09 s | 5.09 s |" in table
    assert table[-1].startswith("Quixote SQL 0.5.1 fails at Q32 on AMD EPYC 7763 with 64 threads (files v1): ")
    assert "| Quixote SQL 0.5.1 | v1 | failed: out of memory | failed: out of memory |" in publish.render(f"threads {place}", summary)
    # It can be the fastest at a query that it ran, and somebody else has to be at Q32.
    summary["tables"][f"{place}/v1"]["engines"][RELEASE]["threads"]["64"]["queries_ms"]["Q07"] = 1.0
    fastest = publish.render(f"fastest {place} 64 {RELEASE}", summary)
    assert "| Quixote SQL 0.5.1 | 42, all others |" in fastest and "1: Q32 |" in fastest


@pytest.mark.parametrize("edit, rounds, message", [
    (lambda report: report["queries"][3]["turn"].update(other_cpu_s=90.0), "*", "other programs"),
    (lambda report: report.update(summary={"simd_ok": False}), "*", "without its vector code"),
    (lambda report: None, "1", "fails in some rounds"),
    # A repeat of two queries, or of all with one run, is no round.
    (lambda report: report.update(queries=report["queries"][31:33]), "*", "does not have every query"),
    (lambda report: report["queries"][5]["samples_ms"].pop(), "*", "timed 3 times"),
    (lambda report: report["queries"][5].update(status="fail"), "*", "does not have every query"),
])
def test_the_times_beside_a_failure_are_checked_like_all_others(data: Path, edit, rounds: str, message: str):
    fail_at_one_query(data, edit, rounds)
    describe(data, extra=FAILURE)
    with pytest.raises(ValueError, match=message):
        publish.collect(data)


def test_times_beside_a_failure_are_from_the_same_cores(data: Path):
    fail_at_one_query(data, pinned_cpus=list(range(100, 164)))
    describe(data, extra=FAILURE)
    with pytest.raises(ValueError, match="other cores"):
        publish.collect(data)


# Polars has no entry in benchmarks/engines.py.
@pytest.mark.parametrize("engine, label, benchmark, query", [("datafusion-pushdown", "DataFusion", "clickbench", "Q32"), ("polars", "Polars plans", "tpch-100", "Q21")])
def test_times_beside_a_failure_are_from_the_same_version(data: Path, engine: str, label: str, benchmark: str, query: str):
    fail_at_one_query(data, engine=engine, part="others", benchmark=benchmark, query=query)
    describe(data, extra=FAILURE.replace("quixote-sql-open@0.5.1", engine).replace("clickbench", benchmark).replace("Q32", query))
    # No result of it is complete, so the version comes from these.
    assert f"| {label} 1.0 | v1 | failed: out of memory |" in publish.render(f"threads {benchmark}/epyc-7763/warm-session", publish.collect(data))
    fresh = next((data / "set").glob(f"warm-session/{benchmark}-v1/others-round-1/{engine}-64t-*.failed.json"))
    fresh.write_text(json.dumps({**json.loads(fresh.read_text()), "version": "2.0"}))
    change(fresh.parent, lambda suite: [run.update(report_sha256=hashlib.sha256(fresh.read_bytes()).hexdigest()) for run in suite["runs"] if run.get("report") == fresh.name])
    with pytest.raises(ValueError, match="No version changes within a set"):
        publish.collect(data)


def test_a_kept_report_has_to_be_what_the_suite_recorded(data: Path):
    fail_at_one_query(data)
    describe(data, extra=FAILURE)
    next((data / "set").rglob("*.failed.json")).write_text("{}")
    with pytest.raises(ValueError, match="not what the suite recorded"):
        publish.collect(data)


def test_a_failure_that_somebody_wrote_down_is_shown_and_has_no_time(data: Path):
    fail(data)
    describe(data, extra=FAILURE + CHARTS.replace("tpch-100/", "clickbench/").replace(', "quixote-sql-open"]', ', "quixote-sql-open@0.5.1"]'))
    summary, place = publish.collect(data), "clickbench/epyc-7763/warm-session"
    said = 'Quixote SQL 0.5.1 fails at Q32 on AMD EPYC 7763 with {} threads (files v1 and v2): "query working memory limit exceeded". It runs with a spill directory.'
    table = publish.render(f"threads {place}", summary)
    assert all(f"| Quixote SQL 0.5.1 | {files} | failed: out of memory | failed: out of memory |" in table for files in ("v1", "v2"))
    assert said.format("64 and 8") in table and "rounds differ: Quixote SQL, ClickHouse local" in table
    queries = publish.render(f"queries {place}/v1 64", summary)
    assert "| Quixote SQL 0.5.1 |" not in queries and "| Q32 | 101 ms |" in queries and said.format(64).replace("v1 and v2", "v1") in queries
    # It cannot be the fastest at any query.
    fastest = publish.render(f"fastest {place} 64 {RELEASE}", summary)
    assert "| Quixote SQL 0.5.1 |" not in fastest and said.format(64) in fastest
    assert "| failed: out of memory |  |" in publish.render("registering clickbench/epyc-7763/first-run 64", summary)
    assert "| opened scans | footers | failed: out of memory |" in publish.render(f"settings {place}/v1 64", summary)
    assert publish.render(f"spread {place}", summary) == "2%"
    for call in (f"time {place}/v1 64 {RELEASE}", f"peak {place}/v1 64 {RELEASE}", f"ratio {place}/v1 64 {RELEASE} {CACHED}"):
        with pytest.raises(ValueError, match="fails at Q32 in"):
            publish.render(call, summary)
    for name, svg in publish.charts_of(summary).items():
        texts = _texts(svg)
        assert not {"Quixote SQL 0.5.1", "Quixote SQL 0.5.1 (v1)"} & set(texts) and {"DuckDB", "DuckDB (v1)"} & set(texts), name
        assert said.format("64 and 8" if "scaling" in name else 64) in " ".join(texts), name
    # On TPC-H it works, and nothing there speaks of the failure.
    assert "fails" not in publish.render(f"threads {WARM}", summary)


def test_a_failure_is_named_only_where_it_is_shown(data: Path):
    # It fails in warm sessions on the v1 files, and nowhere else.
    fail(data, where="warm-session/clickbench-v1")
    describe(data, extra=FAILURE + CHARTS.replace("tpch-100/", "clickbench/"))
    summary, place = publish.collect(data), "clickbench/epyc-7763"
    table = publish.render(f"threads {place}/warm-session", summary)
    assert "| Quixote SQL 0.5.1 | v1 | failed: out of memory | failed: out of memory |" in table and "| Quixote SQL 0.5.1 | v2 | 4.78 s | 28.66 s |" in table
    assert "with 64 and 8 threads (files v1):" in table
    assert "fails" not in publish.render(f"settings {place}/warm-session/v2 64", summary)
    for call in (f"threads {place}/first-run", f"queries {place}/first-run/v1 64", f"registering {place}/first-run 64"):
        assert "fails" not in publish.render(call, summary)
    summary["charts"][0].update(kind="queries", engines=[RELEASE])
    summary["tables"][f"{place}/warm-session/v2"]["engines"][RELEASE] = summary["tables"][f"{place}/warm-session/v1"]["engines"][RELEASE]
    with pytest.raises(ValueError, match="every engine of this chart failed"):
        publish.charts_of(summary)


def test_a_failure_names_the_thread_counts_of_each_file_set(data: Path):
    fail(data, where="warm-session/clickbench-v1", threads=(64,))
    fail(data, where="warm-session/clickbench-v2", threads=(8,))
    describe(data, extra=FAILURE)
    table = publish.render("threads clickbench/epyc-7763/warm-session", publish.collect(data))
    assert "with 64 threads (files v1):" in table and "with 8 threads (files v2):" in table and "64 and 8 threads" not in table


@pytest.mark.parametrize("condition, cells", [(WARM_SESSION, "1 |  |"), (FIRST_RUN, " | 1 |")])
def test_an_engine_that_fails_in_one_condition_keeps_its_reads_in_the_other(data: Path, condition: str, cells: str):
    fail(data, where=f"{condition}/clickbench-*")
    describe(data, extra=FAILURE)
    reads = publish.render("reads clickbench", publish.collect(data))
    assert re.search(rf"\| Quixote SQL 0.5.1, [^|]* \| {re.escape(cells)}", reads), reads


def test_a_place_where_every_engine_fails_has_no_table_of_queries(data: Path, monkeypatch):
    fail(data)
    describe(data, extra=FAILURE)
    summary = publish.collect(data)
    monkeypatch.setattr(publish, "SHOWN", ["quixote-sql-open"])
    for name, table in summary["tables"].items():
        if name.startswith("clickbench"):
            table["engines"]["quixote-sql-open"] = table["engines"][RELEASE]
    text = publish.render("queries clickbench/epyc-7763/warm-session/v2 64", summary)
    assert "Quixote SQL 0.5.1 fails at Q32" in text and "| Query |" not in text


def test_a_copied_failure_is_no_other_round(data: Path):
    fail(data)
    rounds = [round_of(data, FIRST_RUN, "clickbench-v1", n, "release") for n in (1, 2)]
    for directory in rounds:
        (directory / result_name("quixote-sql", 64, FIRST_RUN)).unlink()
        change(directory, lambda suite: suite.update(runs=[run for run in suite["runs"] if run["engine"] == OPENED]))
    shutil.copy(rounds[0] / "suite.json", rounds[1] / "suite.json")
    describe(data, extra=FAILURE)
    with pytest.raises(ValueError, match="release-round-2 has a copy of the run of quixote-sql-open that failed in .*release-round-1"):
        publish.collect(data)


@pytest.mark.parametrize("failing, entry, message", [
    ({}, "", r"quixote-sql-open@0.5.1 at 64 threads failed, and no \[\[failure\]\] in published.toml says so: exit code 1"),
    ({"error": NO_MEMORY.replace("Q32", "Q18")}, FAILURE, "no ..failure.. in published.toml says so"),
    ({"error": "stopped by signal 9 Query Q32 failed."}, FAILURE, "no ..failure.. in published.toml says so"),
    ({"error": f"{NO_MEMORY} no such column Query Q40 failed."}, FAILURE, "no ..failure.. in published.toml says so"),
    ({}, FAILURE.replace("@0.5.1", ""), "no ..failure.. in published.toml says so"),
    ({"rounds": "2"}, FAILURE, "fails in some rounds of clickbench/epyc-7763/first-run/v1 and not in others"),
    (None, FAILURE, "has a ..failure.. of quixote-sql-open@0.5.1 at Q32, but nothing fails like this"),
])
def test_no_failure_slips_onto_or_past_the_page(data: Path, failing: dict | None, entry: str, message: str):
    if failing is not None:
        fail(data, **failing)
    describe(data, extra=entry)
    with pytest.raises(ValueError, match=message):
        publish.collect(data)


def test_a_failure_needs_as_many_rounds_as_a_time(data: Path):
    fail(data)
    shutil.rmtree(round_of(data, FIRST_RUN, "clickbench-v1", 3, "release"))
    describe(data, extra=FAILURE)
    with pytest.raises(ValueError, match=r"clickbench v1 first-run: quixote-sql-open \(release\) at 64 threads failed in 2 of 3 rounds"):
        publish.collect(data)


def test_a_failure_with_limits_of_ours_says_nothing_about_quixote(data: Path):
    fail(data)
    directory = round_of(data, FIRST_RUN, "clickbench-v1", 1, "release")
    (directory / result_name("quixote-sql", 64, FIRST_RUN)).unlink()
    change(directory, lambda suite: suite.update(query_memory_limit="1 GiB", runs=[run for run in suite["runs"] if run["engine"] == OPENED]))
    describe(data, extra=FAILURE)
    with pytest.raises(ValueError, match="with limits of ours"):
        publish.collect(data)


def read_from_disk(directory: Path, bytes_of) -> None:
    """What every query of a first run read from the disk each time, by engine."""
    for path in directory.glob("*first-run.json"):
        report = json.loads(path.read_text())
        for query in report["queries"]:
            query["disk_read_bytes"] = [bytes_of(report["engine"])] * 3
        path.write_text(json.dumps(report))
        change(directory, lambda suite: next(r for r in suite["runs"] if r["result"] == path.name).update(sha256=hashlib.sha256(path.read_bytes()).hexdigest()))


def test_a_table_shows_what_was_read_from_the_disk(data: Path):
    for path in (data / "set").rglob("suite.json"):
        number = int(path.parent.name[-1])
        change(path.parent, lambda suite: [run.update(disk_read_bytes=number * 10**9) for run in suite["runs"]])
        # Twenty-two queries. The rest of what the suite counts is the script's, which brings files back into memory.
        each = number * (10 if path.parent.parent.name.endswith("-v2") else 1) * 10**9 // 22
        read_from_disk(path.parent, lambda engine: each if engine == "clickhouse-local" else 0)
    summary = publish.collect(data)
    table = publish.render(f"disk {FIRST} 64", summary)
    assert "Read from the disk by all queries once" in table and "| Quixote SQL 0.5.1 | v1 | 4.89 s | 0 GB |" in table
    # It takes as long with both file sets, and reads more from one of them.
    assert "ClickHouse local" in publish.render(f"threads {FIRST}", summary).splitlines()[-1]
    assert re.findall(r"\| ClickHouse local 1.0 \| (v.) \| [\d.]+ s \| (\d+ GB) \|", table) == [("v1", "2 GB"), ("v2", "20 GB")]
    # A warm session is one process for all queries, and the suite counts what that reads.
    warm = publish.render(f"disk {WARM} 64", summary)
    assert "Read from the disk in one round" in warm and "| ClickHouse local 1.0 | v1 | 2.67 s | 2 GB |" in warm
    # macOS does not say how much a program read.
    read_from_disk(round_of(data, FIRST_RUN), lambda engine: None)
    with pytest.raises(ValueError, match="nobody recorded what duckdb-metadata-cache read from the disk"):
        publish.render(f"disk {FIRST} 64", publish.collect(data))


def test_a_release_is_not_compared_with_itself(data: Path, monkeypatch):
    monkeypatch.setattr(publish, "same_engine", lambda commit, other: True)
    with pytest.raises(ValueError, match="is the same engine as the release 0.5.1"):
        publish.collect(data)


def test_no_round_is_there_twice_and_none_is_left_out(data: Path):
    describe(data, "set/first-run")
    with pytest.raises(ValueError, match="another entry has the same one"):
        publish.collect(data)
    describe(data, "nothing")
    with pytest.raises(ValueError, match="nothing holds no suite"):
        publish.collect(data)


@pytest.mark.parametrize("engine, files", [("chdb", V2), ("datafusion-metadata-cache", {})])
def test_no_engine_changes_its_version_within_a_set(data: Path, engine: str, files: dict):
    write_suite(data / "new", {(engine, 64): 120.0}, version="2.0", **files)
    describe(data, "new")
    with pytest.raises(ValueError, match=f"{engine} 2.0, and another result has 1.0"):
        publish.collect(data)


def test_a_changed_setting_needs_the_defaults_beside_it_and_a_review(data: Path):
    for path in (data / "set").rglob("suite.json"):
        change(path.parent, lambda suite: suite.update(runs=[r for r in suite["runs"] if r["engine"] != "datafusion"]))
        for report in path.parent.glob("datafusion-64t-*.json"):
            report.unlink()
    with pytest.raises(ValueError, match="no suite of this benchmark has the defaults, datafusion"):
        publish.collect(data)
    write_set(data)
    (data / "review.md").write_text("\n")
    with pytest.raises(ValueError, match="review.md is empty"):
        publish.collect(data)


@pytest.mark.parametrize("turns, message", [
    ([0.0, 0.7, 0.1, 0.8, 0.0], "other programs kept 0.53 CPUs busy for 20 seconds beside duckdb-metadata-cache"),
    ([], "no record of other programs during each query"),
])
def test_a_busy_stretch_counts_although_the_whole_run_was_quiet(data: Path, turns: list[float], message: str):
    write_suite(data / "new", {(CACHED, 64): 150.0}, turns=turns)
    describe(data, "new")
    with pytest.raises(ValueError, match=message):
        publish.collect(data)


def test_a_burst_beside_one_query_keeps_a_result_off_the_page(data: Path):
    path = round_of(data) / result_name("polars", 64, WARM_SESSION)
    report = json.loads(path.read_text())
    report["queries"][3]["turn"] = {"wall_s": 1.0, "cpu_s": 1.0, "other_cpu_s": 5.0}
    path.write_text(json.dumps(report))
    change(path.parent, lambda suite: next(run for run in suite["runs"] if run["result"] == path.name).update(sha256=hashlib.sha256(path.read_bytes()).hexdigest()))
    with pytest.raises(ValueError, match="other programs were too busy beside Q04 of polars"):
        publish.collect(data)


def test_files_that_matter_at_one_thread_count_have_a_row(data: Path):
    for number in (1, 2):
        path = round_of(data, name="tpch-100-v2", number=number) / result_name("polars", 8, WARM_SESSION)
        report = json.loads(path.read_text())
        for query in report["queries"]:
            query.update(median_ms=query["median_ms"] / 2, samples_ms=[ms / 2 for ms in query["samples_ms"]])
        path.write_text(json.dumps({**report, "total_median_ms": report["total_median_ms"] / 2}))
        change(path.parent, lambda suite: next(r for r in suite["runs"] if r["result"] == path.name).update(sha256=hashlib.sha256(path.read_bytes()).hexdigest()))
    table = publish.render(f"threads {WARM}", publish.collect(data))
    assert "| Polars plans 1.0 | v1 | 2.67 s | 16.00 s |\n| Polars plans 1.0 | v2 | 2.67 s | 8.00 s |" in table


def _older(data: Path, directory: Path, condition: str = WARM_SESSION, **more) -> None:
    """List every file of a suite that names no condition."""
    entries = [{"file": path.relative_to(data).as_posix(), "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "condition": condition,
                "load": "Only the cores of the run were watched.", **(more if path.name != "suite.json" else {})} for path in sorted(directory.glob("*.json"))]
    (data / "older.json").write_text(json.dumps({"results": entries}))


def test_a_result_without_a_condition_counts_only_if_its_checksum_is_listed(data: Path):
    write_suite(data / "old", {("chdb", 64): 121.0}, condition=None)
    _older(data, data / "old")
    describe(data, "old", extra='older = "older.json"\n')
    text = (data / "published.toml").read_text()
    chdb = lambda: publish.collect(data)["tables"][f"{WARM}/v1"]["engines"]["chdb"]["threads"]["64"]["rounds_s"]
    assert sorted(chdb()) == [2.64, 2.662, 2.6664, 2.6928]
    report = data / "old" / "chdb-64t.json"
    report.write_text(report.read_text() + " ")
    with pytest.raises(ValueError, match="does not say whether"):
        chdb()
    # One that was set aside does not count, and the others in its directory do.
    write_suite(data / "old", {("chdb", 64): 121.0}, condition=None)
    _older(data, data / "old", set_aside="Other programs used 2.6 CPUs for 20 seconds.")
    (data / "published.toml").write_text(text)
    with pytest.raises(ValueError, match="no engine reports"):
        chdb()
    write_suite(data / "old", {("chdb", 64): 121.0, ("polars", 64): 121.0}, condition=None, turns=[], file_reads={
        "chdb": {"threads": 64, "most_footers": {"count": 9, "query": "Q01", "file": "x"}}})
    _older(data, data / "old", set_aside="Other programs used 2.6 CPUs for 20 seconds.")
    entries = json.loads((data / "older.json").read_text())
    next(e for e in entries["results"] if "polars" in e["file"]).pop("set_aside")
    (data / "older.json").write_text(json.dumps(entries))
    assert sorted(chdb()) == [2.64, 2.6664, 2.6928]
    # Nor does what the suite recorded beside it.
    assert "chdb" not in publish.collect(data)["reads"]["tpch-100/warm-session"]


@pytest.mark.parametrize("change_entry", [{"condition": "warm"}, {"load": ""}])
def test_a_list_of_older_results_says_what_each_of_them_is(data: Path, change_entry: dict):
    write_suite(data / "old", {("chdb", 64): 121.0}, condition=None)
    _older(data, data / "old", **change_entry)
    describe(data, "old", extra='older = "older.json"\n')
    with pytest.raises(ValueError, match="needs a condition, and what is known"):
        publish.collect(data)


def test_quixote_is_the_same_if_only_the_benchmarks_changed(tmp_path: Path, monkeypatch):
    def git(*command: str) -> str:
        return subprocess.run(["git", "-c", "user.name=a", "-c", "user.email=a@example.com", *command], cwd=tmp_path, check=True, capture_output=True, text=True).stdout.strip()

    def commit(path: str) -> str:
        (tmp_path / path).parent.mkdir(exist_ok=True)
        (tmp_path / path).write_text(path)
        git("add", ".")
        git("commit", "-qm", path)
        return git("rev-parse", "HEAD")

    git("init", "-q")
    monkeypatch.setattr(publish, "ROOT", tmp_path)
    first, scripts, notes, engine = (commit(path) for path in ("src/a.cc", "benchmarks/a.py", "README.md", "src/b.cc"))
    assert publish.same_engine(first, scripts) and publish.same_engine(first, notes) and not publish.same_engine(notes, engine)
    with pytest.raises(ValueError, match="fetch them first"):
        publish.same_engine(first, "f" * 40)


def test_pages_are_written_from_the_summary_and_checked(data: Path, tmp_path: Path):
    summary, page = publish.collect(data), tmp_path / "page.md"
    call = f"time {WARM}/v1 64 {CACHED}"
    page.write_text(f"It takes <!-- benchmarks: {call} -->9 s<!-- /benchmarks -->.\n\n"
                    f"<!-- benchmarks: queries {WARM}/v1 64 --><!-- /benchmarks -->\nEnd.\n")
    assert publish.update([page], summary, write=False) == [page]
    assert publish.update([page], summary, write=True) == [page]
    text = page.read_text()
    assert f"It takes <!-- benchmarks: {call} -->3.33 s<!-- /benchmarks -->.\n" in text
    assert "-->\n\n**Warm session**, TPC-H SF 100, `v1` files, AMD EPYC 7763." in text
    assert "\n| Query | Quixote SQL | Quixote SQL 0.5.1 | Quixote plans | Quixote plans 0.5.1 | DuckDB | DuckDB development build | ClickHouse local | chDB | DataFusion | Polars plans |" in text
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
    assert "AMD EPYC 7763, 64 threads" in totals
    rows = [text for text in totals if text in ("DuckDB", "Polars plans", "v1", "v2") or text.startswith(("Quixote SQL", "3.33", "2.00", "2.22", "2.44"))]
    assert rows == ["Quixote SQL", "v1", "2.22 s", "Quixote SQL 0.5.1", "v1", "2.44 s", "v1", "2.00 s", "v1",
                    "DuckDB", "v1", "3.33 s", "v2", "2.00 s", "v1", "v2", "v1", "v1", "v1", "Polars plans", "v1"]
    (long, short, coming, _), (ours, released) = _bars(charts["totals-light.svg"], "DuckDB"), _bars(charts["totals-light.svg"], "Quixote SQL")
    assert [short / long, coming / long, ours / long, released / long] == pytest.approx([0.6, 160 / 150, 2.222 / 3.333, 2.444 / 3.333], abs=0.002)
    assert {"DuckDB (v1)", "DuckDB (v2)", "Quixote SQL (v1)", "Q01", "Q22"} <= set(_texts(charts["queries-light.svg"]))


def test_an_overview_has_the_suites_beside_each_other(data: Path):
    describe(data, extra=f"""
[[chart]]
name = "overview"
kind = "overview"
title = "Total time"
subtitle = "Every query has run once before"
engines = ["quixote-sql-open", "polars", "{CACHED}"]
at = [["{WARM}", 64], ["{WARM.replace("tpch-100", "clickbench")}", 64]]
""")
    drawn = publish.charts_of(publish.collect(data))["overview-light.svg"]
    texts = _texts(drawn)
    assert {"Total time", "Every query has run once before", "TPC-H SF 100, 22 queries", "ClickBench, 43 queries"} <= set(texts)
    # Polars does not run ClickBench. Nobody should take a missing bar for a very short one.
    assert texts.count("not measured") == 1 and "chDB" not in texts
    # DuckDB takes 3.33 and 2.00 s on TPC-H and 6.51 and 3.91 s on ClickBench, and it is the slowest here. So its bars are the longest in both.
    (tpch, tpch_v2, clickbench, clickbench_v2) = _bars(drawn, "DuckDB")
    assert (tpch, tpch_v2 / tpch, clickbench_v2 / clickbench) == pytest.approx((clickbench, 0.6, 0.6), abs=0.01)
    assert ["3.3 s", "2.0 s", "6.5 s", "3.9 s"] == [text for text in texts if text in ("3.3 s", "2.0 s", "6.5 s", "3.9 s")]


@pytest.mark.parametrize(("files", "winner", "saved"), [("v1", "ClickHouse local", "20% less time"), ("v2", "DuckDB", "25% less time")])
def test_a_chart_of_two_engines_has_the_bar_on_the_side_of_the_faster_one(data: Path, files: str, winner: str, saved: str):
    describe(data, extra=f"""
[[chart]]
name = "two"
kind = "against"
title = "Who is faster"
subtitle = "Of two engines"
engines = ["{CACHED}", "clickhouse-local"]
files = "{files}"
at = [["{WARM}", 8], ["{WARM}", 64]]
""")
    summary = publish.collect(data)
    drawn = publish.charts_of(summary)["two-dark.svg"]
    texts = _texts(drawn)
    assert {"DuckDB is faster", "ClickHouse local is faster", "Server, 8 threads", "Server, 64 threads"} <= set(texts) and texts.count(saved) == 2
    bars = [node for node in ET.fromstring(drawn).iter(f"{SVG}path") if node.get("fill")]
    assert [node.get("fill") for node in bars] == [draw.COLORS[winner]["dark"]] * 2
    # The first number is where a bar begins, in the middle, and the second where it ends.
    begin, end = map(float, re.match(r"M([\d.]+) [\d.]+H([\d.]+)", bars[0].get("d")).groups())
    assert (end > begin) == (winner == "DuckDB")
    # 4% apart, and so are the rounds of one of them.
    engines = summary["tables"][f"{WARM}/{files}"]["engines"]
    engines[CACHED]["threads"]["64"].update(total_s=10.0, rounds_s=[9.8, 10.2])
    engines["clickhouse-local"]["threads"]["64"].update(total_s=10.4, rounds_s=[10.4, 10.4])
    tie = publish.charts_of(summary)["two-dark.svg"]
    assert [_texts(tie).count(text) for text in (saved, "about the same")] == [1, 1]
    assert len([node for node in ET.fromstring(tie).iter(f"{SVG}path") if node.get("fill")]) == 1
    engines[CACHED]["threads"]["8"].update(total_s=20.0, rounds_s=[20.0, 20.0])
    engines["clickhouse-local"]["threads"]["8"].update(total_s=20.1, rounds_s=[20.1, 20.1])
    with pytest.raises(ValueError, match=f"{CACHED} and clickhouse-local take about as long everywhere"):
        publish.charts_of(summary)


def test_a_chart_names_the_next_fastest_engine_of_each_cell(data: Path):
    describe(data, extra=f"""
[[chart]]
name = "next"
kind = "runner_up"
title = "Quixote and the next fastest engine"
subtitle = "Total time"
ours = "{OPENED}"
at = [["{WARM}", 64], ["{WARM}", 8]]
""")
    summary = publish.collect(data)
    # DuckDB takes 2.00 s with the v2 files, and Quixote 2.22 s.
    with pytest.raises(ValueError, match=f"{CACHED} is not behind {OPENED} in {WARM}/v2 at 64 threads"):
        publish.charts_of(summary)
    for files in ("v1", "v2"):
        for cell in summary["tables"][f"{WARM}/{files}"]["engines"][OPENED]["threads"].values():
            cell["total_s"] /= 2
    # Our own plans are faster than these 2.67 s, and they are no other engine.
    summary["tables"][f"{WARM}/v1"]["engines"]["polars"]["threads"]["64"]["total_s"] = 2.4
    drawn = publish.charts_of(summary)["next-light.svg"]
    texts = _texts(drawn)
    assert {"Server, 64 threads", "Server, 8 threads", "TPC-H SF 100", "V1 files", "V2 files"} <= set(texts)
    assert {"1.1 s, Polars plans 2.4 s", "1.1 s, DuckDB 2.0 s", "\u221254%", "\u221244%"} <= set(texts)
    faint = [node.get("d") for node in ET.fromstring(drawn).iter(f"{SVG}path") if node.get("opacity") == "0.3"]
    ours = _bars(drawn, "Quixote SQL")
    assert len(faint) == len(ours) == 4 and [length / 186 for length in ours[:2]] == pytest.approx([1.111 / 2.4, 1.111 / 2.0], abs=0.01)
    # A lead of 4% that the rounds show too is none.
    summary["tables"][f"{WARM}/v1"]["engines"]["polars"]["threads"]["64"].update(total_s=1.155, rounds_s=[1.13, 1.18])
    with pytest.raises(ValueError, match=f"polars is not behind {OPENED} in {WARM}/v1 at 64 threads"):
        publish.charts_of(summary)


def test_a_release_of_quixote_is_paler_than_main(data: Path):
    describe(data, extra=CHARTS)
    charts = publish.charts_of(publish.collect(data))
    for name in ("totals", "scaling"):
        marks = [node for node in ET.fromstring(charts[f"{name}-dark.svg"]).iter(f"{SVG}path")
                 if draw.COLORS["Quixote SQL"]["dark"] in (node.get("fill"), node.get("stroke"))]
        assert len(marks) > 1 and sum(node.get("opacity") is not None for node in marks) * 2 == len(marks)


def test_a_chart_cannot_show_an_engine_without_results(data: Path):
    describe(data, extra=CHARTS.replace('"quixote-sql-open"]', '"acero"]'))
    with pytest.raises(ValueError, match="the pages do not show acero"):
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


def test_every_round_times_each_query_three_times(data: Path, monkeypatch, capsys):
    describe(data)
    (data / "published.toml").write_text((data / "published.toml").read_text().replace('["set"]', '["short"]'))
    write_suite(data / "short", {(CACHED, 64): 150.0}, timed_runs=1)
    with pytest.raises(ValueError, match="short timed each query 1 times and not 3"):
        publish.collect(data)
    monkeypatch.setattr(sys, "argv", ["publish_benchmarks.py", "accept", str(data / "short")])
    publish.main()  # A trial may be short.
    assert "Accepted" in capsys.readouterr().out


def test_single_results_are_checked_before_a_set_is_complete(data: Path, monkeypatch, capsys):
    def run(*directories: Path) -> None:
        monkeypatch.setattr(sys, "argv", ["publish_benchmarks.py", "accept", *map(str, directories)])
        publish.main()

    run(round_of(data), round_of(data, FIRST_RUN, "clickbench-v2"))
    out = capsys.readouterr().out
    assert f"Accepted: {WARM}/v1, " in out and "Accepted: clickbench/epyc-7763/first-run/v2, " in out
    write_suite(data / "ours", {(OPENED, 64): 100.0}, memory_limit="16 GiB")
    with pytest.raises(ValueError, match="with limits of ours"):
        run(data / "ours")
    with pytest.raises(SystemExit):
        run(data / "nothing")
    # A trial finds out whether everything works, so there no failure is accepted.
    fail(data)
    with pytest.raises(ValueError, match="no result for quixote-sql-open at 64 threads .failed.: exit code 1"):
        run(round_of(data, FIRST_RUN, "clickbench-v1", 1, "release"))


def test_the_documentation_build_checks_the_pages_without_pyarrow():
    code = "import sys; sys.modules['pyarrow'] = None; sys.path.insert(0, 'scripts'); import publish_benchmarks as p; print(*sorted({c.engine for name, c in p.CONFIGURATIONS.items() if p.has_client(name)}))"
    done = subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    from benchmarks import bench_client

    assert done.stdout.split() == sorted(bench_client.CLIENTS)


def test_check_fails_until_write_has_run(data: Path, monkeypatch, capsys):
    describe(data, extra=CHARTS)
    page = data / "page.md"
    page.write_text(f"<!-- benchmarks: time tpch-100/epyc-7763/warm-session/v1 64 {CACHED} --><!-- /benchmarks -->, <!-- benchmarks: summary_file --><!-- /benchmarks -->\n")
    # Here the results and the pages are in one repository, as they are in ours on two branches.
    for name, value in (("ROOT", data), ("ASSETS", data), ("PAGES", [page])):
        monkeypatch.setattr(publish, name, value)

    for name in ("GIT_CONFIG_GLOBAL", "GIT_CONFIG_SYSTEM"):  # Nothing of the host, such as its hooks.
        monkeypatch.setenv(name, os.devnull)

    def git(*command: str) -> str:
        return subprocess.run(["git", "-c", "user.name=user-a", "-c", "user.email=user-a@example.com", *command], cwd=data, check=True, capture_output=True, text=True).stdout.strip()

    def commit(message: str) -> str:
        git("add", "-A")
        git("commit", "-q", "-m", message)
        return git("rev-parse", "HEAD")

    def run(*command: str) -> int:
        monkeypatch.setattr(sys, "argv", ["publish_benchmarks.py", *command])
        try:
            publish.main()
        except SystemExit as error:
            return error.code
        return 0

    git("init", "-q")
    with pytest.raises(ValueError, match="link to benchmarks.json in one commit, and not in none"):
        run("check")
    assert run("collect", str(data)) == 0
    with pytest.raises(ValueError, match="commit .*benchmarks.json first"):
        run("write", str(data))
    first = commit("Add a set")
    assert (run("write", str(data)), run("check")) == (0, 0)
    assert f"/blob/{first}/benchmarks.json" in page.read_text()
    # The pages belong to their commit, whatever comes later on the branch.
    (data / "benchmarks.json").write_text("{}")
    commit("Add another")
    assert run("check") == 0
    page.write_text(page.read_text().replace(" s<!--", " h<!--"))
    assert run("check") == 1
    page.write_text(page.read_text().replace(" h<!--", " s<!--"))
    (data / "totals-dark.svg").write_text("edited")
    capsys.readouterr()
    assert run("check") == 1
    assert capsys.readouterr().out == "Differs from the summary: totals-dark.svg\n"
