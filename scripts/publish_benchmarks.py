"""Write the benchmark numbers on our pages from one checked summary.

Nobody types a time, a ratio, a version or a setting into a page. This script
collects them from a checkout of the `benchmark-data` branch, and refuses results
that a reader could not trust. It then writes them between markers in the pages:

  uv run --no-sync python scripts/publish_benchmarks.py collect build/benchmark-data
  git -C build/benchmark-data commit ...  # benchmarks.json with the results that it is from
  uv run --no-sync python scripts/publish_benchmarks.py write build/benchmark-data
  uv run --no-sync python scripts/publish_benchmarks.py check

The summary, `benchmarks.json`, has every number and is large, so it stays on that branch. The pages link to it
at the commit that they were made from, and `check` compares them with the file in that commit. So a page and its
numbers belong together, whatever happens on the branch later.

`published.toml` on that branch names the directories of one set of measurements, and the
commit of Quixote that they measure (`main`). With `release` the tables also have the last
release, to compare the two. `also` names commits that count as `main`, because a control
showed that they take the same time. Every suite in these directories
counts, so a round that we do not like cannot be left out silently. benchmarks/whole_set.py
says what a set needs, and here an incomplete one is an error. A set has all machines, unless
`machines` in that file names those whose results are ready. `not_in_tables` names engines that a
page mentions only in its text. Where a set has them, it needs all of their rounds. An engine's own client runs only on
our Linux machines, so `comparisons` can name suites of a machine that is not ready yet. Only
their comparisons with the clients count, and not their times. A machine that we could not measure
again keeps its results of the set before: `[[earlier]]` names it, the `data` or the `condition` if that is
not all, and the `main`, `also` and `version` of that set. Every table and chart with such results says so.
Fewer threads take hours more, so `[[later]]` can name a `machine` and the `threads` whose results are
not there yet. The marker `not_ready` tells a reader.

A marker in a page names one of the functions of `Pages` below and its arguments:

  <!-- benchmarks: threads tpch-100/epyc-7763/warm-session --><!-- /benchmarks -->

docs/benchmarking.md says what the two conditions are. Each has tables and charts of
its own, and all of them name it.

To look at a sweep that is not for publication, draw it as it is:

  uv run --no-sync python scripts/publish_benchmarks.py local build/tpch-results/sf10
"""
from __future__ import annotations

import argparse
from collections.abc import Iterable
import hashlib
import json
from pathlib import Path
import re
from statistics import median
import subprocess
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "scripts")]

from benchmarks.conditions import FIRST_RUN, TITLES, WARM_SESSION, condition_of, older_results, read_report  # noqa: E402
from benchmarks.engines import CONFIGURATIONS, configurations_of, describe, has_client, ran_as_configured  # noqa: E402
from benchmarks.tpch.cpus import busiest_stretch  # noqa: E402
from benchmarks.whole_set import MACHINES, Machine, QUIXOTE, RELEASE, ROUND_MARGIN, SHOWN, TIMED_RUNS, TPCH_ONLY, cells, rounds_needed  # noqa: E402
import draw_benchmarks as draw  # noqa: E402
import render_benchmark_charts as charts  # noqa: E402
from benchmarks.tpch.cpus import disturbed_queries  # noqa: E402

ASSETS = ROOT / "docs" / "user" / "assets"
SUMMARY = "benchmarks.json"  # At the top of the branch benchmark-data.
PAGES = [ROOT / "README.md", ROOT / "benchmarks" / "README.md", *sorted((ROOT / "docs" / "user").rglob("*.md"))]
BRANCH = "https://github.com/kenn-io/quixote/tree/benchmark-data"
LINK = re.compile(rf"{re.escape(BRANCH.split('/tree/')[0])}/blob/([0-9a-f]{{40}})/{re.escape(SUMMARY)}")
MARKER = re.compile(r"(<!-- benchmarks: (?P<call>[^>]+?) -->)(?P<body>(?:(?!<!-- benchmarks).)*?)(<!-- /benchmarks -->)", re.DOTALL)

LABELS = {machine.name: machine.label for machine in MACHINES.values()}
PLACES = {"epyc-7763": "Server", "ryzen-ai-9-hx-370": "Mini-PC", "m5max": "Laptop"}
# What can change how fast Quixote is: everything but these.
NOT_THE_ENGINE = (".github", "benchmarks", "docs", "examples", "scripts", "tests", "uv.lock", "*.md")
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
    "acero": ("Acero plans", "hand-written plans", "nothing"),
}


def _label(engine: str) -> str:
    """`quixote-sql-open@0.5.1` is Quixote's release 0.5.1, and without a version it is the commit of main."""
    name, _, release = engine.partition("@")
    label = OURS[name][0] if name in OURS else CONFIGURATIONS[name].label.split(" (")[0]
    return f"{label} {release}".rstrip()


def _place(table: str) -> str:
    """tpch-100/epyc-7763/first-run for tpch-100/epyc-7763/first-run/v1."""
    return "/".join(table.split("/")[:3])


def _parts(place: str) -> tuple[str, str, str]:
    """The data, the machine and the condition of a table, as a reader should see them."""
    try:
        data, machine, condition = place.split("/")
        return DATA[data], LABELS[machine], TITLES[condition]
    except (KeyError, ValueError):
        raise ValueError(f"{place!r} does not name the data, the machine and the condition, as in "
                         "tpch-100/epyc-7763/warm-session") from None


def same_engine(commit: str, other: str) -> bool:
    """Whether two commits build the same Quixote. The benchmark scripts beside it may differ."""
    done = subprocess.run(["git", "diff", "--quiet", commit, other, "--", ".", *(f":(exclude){path}" for path in NOT_THE_ENGINE)],
                          cwd=ROOT, capture_output=True, text=True)
    if done.returncode > 1:
        raise ValueError(f"cannot compare {commit} with {other}; fetch them first: {done.stderr.strip()}")
    return not done.returncode


def _new_version(spec: dict) -> str:
    """What the page calls the commit of main: the version that it was released as, if published.toml says so."""
    return spec.get("version") or f"main ({spec['main'][:8]})"


def _name(engine: str, commit: str, spec: dict) -> str:
    """The name of an engine in the tables. Quixote can be there twice: one commit of main, and the last release beside it."""
    if engine not in QUIXOTE or any(same_engine(commit, known) for known in (spec["main"], *spec.get("also", []))):
        return engine
    if (release := spec.get("release")) and same_engine(commit, f"v{release}"):
        return f"{engine}@{release}"
    raise ValueError(f"{engine} ran from {commit}, which is " + (f"neither the release {release} nor" if release else "not") + f" main at {spec['main']}")


def _covers(entry: dict, place: str) -> bool:
    """Whether this [[earlier]] of published.toml, or of the summary, is about the results of this place."""
    data, machine, condition, *_ = place.split("/")
    return entry["machine"] == machine and data in (entry.get("data") or [data]) and condition == (entry.get("condition") or condition)


def _edition(spec: dict, table: str) -> dict:
    """What published.toml says about the results of this table: those of an earlier set have its commits and its version."""
    found = [entry for entry in spec.get("earlier", []) if _covers(entry, table)]
    if len(found) > 1:
        raise ValueError(f"published.toml has more than one [[earlier]] for {table}")
    # It compares with a release only if its own entry names one.
    return {**spec, "also": [], "release": None, **found[0]} if found else spec


def _runs(runs: list[dict]) -> str:
    return ", ".join(f"{run['engine']} at {run['threads']} threads ({run['status']})" for run in runs)


def _kept(directory: Path, run: dict, names: set[str], timed_runs: int) -> dict | None:
    """The report of a run in which a query failed. It has the times of all others. A process that died has left none."""
    if "report" not in run:
        return None
    raw = (directory / run["report"]).read_bytes()
    if hashlib.sha256(raw).hexdigest() != run["report_sha256"]:
        raise ValueError(f"{directory / run['report']} is not what the suite recorded")
    report = json.loads(raw)
    queries = report["queries"]
    failed = {q["query"] for q in queries if q["status"] != "pass"}
    if sorted(q["query"] for q in queries) != sorted(names) or failed != set(re.findall(r"Query (Q\d+) failed", run["error"])) \
            or any(len(q["samples_ms"]) != timed_runs for q in queries if q["status"] == "pass"):
        raise ValueError(f"{directory / run['report']} does not have every query that {run['engine']} did not fail at, timed {timed_runs} times")
    return report


def _load(directory: Path, older: dict[str, dict]) -> dict:
    """One suite's reports, checked as for a chart: complete, unchanged, verified, clean and quiet. The caller judges the `failed` runs."""
    suite = read_report(directory / "suite.json", older)
    clickbench = suite.get("benchmark") == "clickbench"
    loaded = (charts.load_clickbench if clickbench else charts.load_tpch)(directory, older=older)
    host = suite["host"]
    machine = MACHINES[host["cpu_model"], host["visible_cpus"]]
    # The list of older results says what went wrong in their suites.
    bad = [] if suite["older"] else [run for run in suite["runs"] if run.get("status", "ok") != "ok"]
    if again := [run for run in bad if run["status"] != "failed"]:
        raise ValueError(f"{directory} has no result for {_runs(again)}; run the suite again")
    bad = [{**run, "kept": _kept(directory, run, charts.CLICKBENCH_QUERY_NAMES if clickbench else charts.QUERY_NAMES, suite["timed_runs"])} for run in bad]
    for run in bad:
        cpus = run.get("cpus") or run.get("pinned_cpus") or []
        if run["kept"] and loaded["placements"].setdefault(run["threads"], cpus) != cpus:
            raise ValueError(f"{directory}: {run['engine']} ran on other cores than another engine at {run['threads']} threads")
    reports = [*((engine, report) for engine, series in loaded["reports"].items() for report in series.values()),
               *((run["engine"], run["kept"]) for run in bad if run["kept"])]
    if suite["pin"] != "physical" and not charts._is_macos_suite(suite):
        raise ValueError(f"{directory}: the engines were not bound to cores, so nobody can say how many they had")
    if any(report.get("summary", {}).get("simd_ok") is False for _, report in reports):
        raise ValueError(f"{directory}: Quixote ran without its vector code")
    limits = {name: suite[name] for name in ("io_threads", "memory_limit", "query_memory_limit", "max_spill_bytes") if name in suite}
    # Also if it failed: with limits of ours, that would say nothing about Quixote.
    if not set(limits.values()) <= {"default", "none"} and set(QUIXOTE) & {*loaded["reports"], *(run["engine"] for run in bad)}:
        raise ValueError(f"{directory}: Quixote ran with limits of ours, and not with its defaults: {limits}")
    for engine, report in reports:
        if not ran_as_configured(engine, report):
            raise ValueError(f"{directory}: {engine} {report.get('version')} ran with other settings than benchmarks/engines.py has, or in another version, and the page would show what that file has")
        # The list of older results says what is known about them.
        if (most := busiest_stretch(report)) is None and not report.get("older"):
            raise ValueError(f"{directory}: {engine} has no record of other programs during each query; run the suite with --lock")
        if (most or 0.0) > machine.background_cpus:
            raise ValueError(f"{directory}: other programs kept {most:.2f} CPUs busy for 20 seconds beside {engine}")
        if queries := disturbed_queries(report, machine.background_cpus):
            raise ValueError(f"{directory}: other programs were too busy beside {', '.join(queries)} of {engine}")
    if any((run.get("environment") or run.get("host_env") or {}).get("temporary_file_system") in ("tmpfs", "ramfs") for run in suite["runs"]):
        raise ValueError(f"{directory}: temporary files went into memory, so a query that needs them had less memory than another")
    files = (suite.get("rewrite") or {}).get("parquet_version")
    # V1 files that DuckDB wrote are a control, not the published V1 files.
    files = {None: "v1", "V1": "v1-duckdb", "V2": "v2"}[files]
    return {**loaded, "failed": bad, "table": f"{'clickbench' if clickbench else 'tpch-' + suite['data_scale']}/{machine.name}/{condition_of(suite, directory)}/{files}"}


def _medians(rounds: list[dict]) -> dict[str, float]:
    """The median of every timed run of every round, for each query that did not fail."""
    queries: dict[str, list[float]] = {}
    for report in rounds:
        for q in report["queries"]:
            if q["status"] == "pass":
                queries.setdefault(q["query"], []).extend(q["samples_ms"])
    return {q: round(median(samples), 3) for q, samples in sorted(queries.items())}


def _pool(rounds: list[dict], disk: list[int | None]) -> dict:
    """What the page shows of an engine that ran every query."""
    registering: dict[str, list[float]] = {}
    for report in rounds:
        for q in report["queries"]:
            registering.setdefault(q["query"], []).extend(q.get("register_ms") or [])
    medians = _medians(rounds)
    if any("disk_read_bytes" in q for r in rounds for q in r["queries"]):
        # Before each first run, the script brings back into memory what earlier queries pushed out. The suite
        # counts that too. So add up what the queries read themselves, in one pass over all of them.
        disk = [sum(reads) if None not in reads else None
                for r in rounds for reads in zip(*(q["disk_read_bytes"] for q in r["queries"]))]
    peaks = [q["peak_working_bytes"] for r in rounds for q in r["queries"] if q.get("peak_working_bytes")]
    return {"total_s": round(sum(medians.values()) / 1e3, 3), "rounds_s": [round(r["total_median_ms"] / 1e3, 6) for r in rounds],
            "queries_ms": medians,
            **({"register_s": round(sum(map(median, registering.values())) / 1e3, 3)} if all(registering.values()) else {}),
            **({"disk_bytes": round(sum(disk) / len(disk))} if disk and None not in disk else {}),
            **({"peak_bytes": max(peaks)} if peaks else {})}


def _machines(spec: dict) -> list[Machine]:
    """The machines of this set. Each of them has to be complete, and no result of another one may be there."""
    known = {machine.name: machine for machine in MACHINES.values()}
    named = spec.get("machines", list(known))
    if not named or not set(named) <= set(known):
        raise ValueError(f"machines in published.toml has to name some of {', '.join(known)}: {named}")
    return [machine for name, machine in known.items() if name in named]


def _recorded(field: str, loaded: dict) -> list[tuple[str, dict]]:
    """What a suite recorded beside a result counts only if the result does."""
    return [(engine, entry) for engine, entry in loaded["suite"].get(field, {}).items() if entry["threads"] in loaded["reports"].get(engine, {})]


def _refuse_a_trial(name: str, suite: dict) -> None:
    if suite["timed_runs"] < TIMED_RUNS:
        raise ValueError(f"{name} timed each query {suite['timed_runs']} times and not {TIMED_RUNS}")


def _add_comparisons(clients: dict, name: str, loaded: dict) -> None:
    """How long our script and the engine's own client took in this suite."""
    benchmark, machine, *_ = loaded["table"].split("/")
    for engine, check in _recorded("client_checks", loaded):
        if not check["ok"]:
            raise ValueError(f"{name}: our script made {engine} slower than its own client did")
        if "question" in check:
            raise ValueError(f"{name}: our script is much faster than {engine}'s own client, and nobody has explained it: {check['question']}")
        clients.setdefault(benchmark, {}).setdefault(engine, {}).setdefault(check["version"], []).append(
            {"machine": machine, **{k: check[k] for k in ("threads", "script_ms", "client_ms", "explained") if k in check}})


def _missing(tables: dict, clients: dict, spec: dict, machines: list[Machine]) -> list[str]:
    """What the set lacks to be complete, on any of these machines. It may leave out an engine that is only in a text, but no round of it."""
    found = []
    for machine in machines:
        for cell in cells(machine):
            here = f"{cell.data}/{machine.name}/{cell.condition}/{cell.files}"
            edition = _edition(spec, here)
            release = edition.get("release")
            if cell.part == RELEASE and not release or any(machine.name == entry["machine"] and cell.threads in entry["threads"] for entry in spec.get("later", [])):
                continue
            engines = tables.get(here, {}).get("engines", {})
            name = f"{cell.engine}@{release}" if cell.part == RELEASE else cell.engine
            result = engines.get(name, {}).get("threads", {}).get(str(cell.threads), {})
            # The set before can have it where this one does not.
            if cell.engine in spec.get("not_in_tables", []) and not any(name in t["engines"] for place, t in tables.items() if place.split("/")[:2] == [cell.data, machine.name]
                                                                       and _edition(spec, place)["main"] == edition["main"]):
                continue
            if "fails" in result:
                if result["rounds"] < cell.rounds:
                    found.append(f"{machine.name}: {cell} failed in {result['rounds']} of {cell.rounds} rounds")
                continue
            rounds = result.get("rounds_s", [])
            if (needed := rounds_needed(cell, rounds)) > len(rounds):
                found.append(f"{machine.name}: {cell} has {len(rounds)} of {needed} rounds")
            if has_client(cell.engine) and cell.engine in SHOWN:
                version = engines.get(name, {}).get("version")
                if version and version not in clients.get(cell.data, {}).get(cell.engine, {}):
                    found.append(f"nobody compared {cell.engine} {version} with its own client on {cell.data}")
    return list(dict.fromkeys(found))


def collect(data: Path) -> dict:
    """Read the suites below the directories that published.toml names. Refuse them unless a reader could check them, and all are there."""
    spec = tomllib.loads((data / "published.toml").read_text())
    # Someone who knows the other engines has to have looked at how we ran them.
    if not (data / spec["review"]).read_text().strip():
        raise ValueError(f"{spec['review']} is empty")
    if "release" in spec and same_engine(spec["main"], f"v{spec['release']}"):
        raise ValueError(f"main at {spec['main']} is the same engine as the release {spec['release']}, so there is nothing to compare")
    older = older_results(data / spec["older"]) if "older" in spec else {}
    machines = _machines(spec)
    directories: list[Path] = []
    for name in spec["rounds"]:
        below = sorted(path.parent for path in (data / name).rglob("suite.json"))
        if not below or set(below) & set(directories):
            raise ValueError(f"{name} holds no suite, or another entry has the same one")
        directories += below
    tables: dict[str, dict] = {}
    pooled: dict[tuple[str, str, int], list[dict]] = {}
    disk: dict[tuple[str, str, int], list[int | None]] = {}
    clients: dict[str, dict[str, dict[str, list[dict]]]] = {}
    reads: dict[str, dict] = {}
    cores: dict[tuple[str, int], list[int]] = {}
    versions: dict[tuple[str, str], str] = {}
    copies: dict[str, str] = {}
    for name in spec.get("comparisons", []):
        loaded = _load(data / name, older)
        if loaded["table"].split("/")[1] in (m.name for m in machines):
            raise ValueError(f"{name} is from a machine whose times are on the page, so it belongs to the rounds")
        if not _recorded("client_checks", loaded):
            raise ValueError(f"{name} compares no engine with its own client")
        _refuse_a_trial(name, loaded["suite"])
        _add_comparisons(clients, name, loaded)
    def checked_version(engine: str, shown: str, recorded: str) -> str:
        """The version that the page shows. Every result of an engine goes through here, also one with a failed query."""
        version = "" if "@" in shown else _new_version(edition) if engine in QUIXOTE else recorded
        family = edition["main"], CONFIGURATIONS[engine].pinned if engine in CONFIGURATIONS else shown
        if versions.setdefault(family, version) != version:
            raise ValueError(f"{name} has {engine} {version}, and another result has {versions[family]}. No version changes within a set")
        return version

    failures = spec.get("failure", [])
    failed: dict[tuple[str, str, int], list[tuple[dict, dict | None]]] = {}
    for directory in directories:
        name, loaded = directory.relative_to(data).as_posix(), _load(directory, older)
        suite, (benchmark, machine, condition, _) = loaded["suite"], loaded["table"].split("/")
        edition = _edition(spec, loaded["table"])
        if machine not in (m.name for m in machines):
            raise ValueError(f"{name} is from {machine}, which machines in published.toml does not name")
        # Such a result would have a column of its own, which nothing else in the set can fill.
        counts = next(m.threads for m in machines if m.name == machine)
        if other := [f"{run['engine']} at {run['threads']} threads" for run in suite["runs"] if run["threads"] not in counts]:
            raise ValueError(f"{name} has {', '.join(other)}. A set has {', '.join(map(str, counts))} threads on {machine}, so leave these results out")
        # Older suites do not name the exact files.
        table = tables.setdefault(loaded["table"], {"dataset_sha256": suite["dataset_sha256"], "timed_runs": suite["timed_runs"], "manifest": None,
                                                    "source_manifest": None, "engines": {}})
        if (suite["dataset_sha256"], suite["timed_runs"]) != (table["dataset_sha256"], table["timed_runs"]):
            raise ValueError(f"{name} did not read the same files as often as the other rounds of {loaded['table']}")
        _refuse_a_trial(name, suite)
        for record in loaded["records"]:
            # Two runs never take the same time for every query.
            if (first := copies.setdefault(record["sha256"], name)) != name:
                raise ValueError(f"{name} has a copy of {record['result']} from {first}, which is no other round")
        for field, value in (("manifest", suite.get("manifest_sha256")), ("source_manifest", (suite.get("rewrite") or {}).get("source_manifest_sha256"))):
            table[field] = table[field] or value
        for threads, cpus in loaded["placements"].items():
            if cores.setdefault((f"{benchmark}/{machine}", threads), cpus) != cpus:
                raise ValueError(f"{name} used other cores at {threads} threads than the rounds before it")
        _add_comparisons(clients, name, loaded)
        # How often an engine reads a footer is said once for all machines, so an earlier set does not count.
        for engine, count in _recorded("file_reads", loaded) if edition is spec else ():
            reads.setdefault(f"{benchmark}/{condition}", {}).setdefault(_name(engine, loaded["commits"][engine], edition), count["most_footers"])
        for run in loaded["failed"]:
            # It has no result to compare. But no machine starts the same run twice at one time.
            if (first := copies.setdefault(f"{machine} {run['engine']} {run['threads']} {run['started_utc']}", name)) != name:
                raise ValueError(f"{name} has a copy of the run of {run['engine']} that failed in {first}, which is no other round")
            shown = _name(run["engine"], suite["source"]["commit"], edition)
            # A failure is a result only if somebody looked into it and wrote it down. Then the page shows it.
            # A run can go on after a query that failed, so an entry fits only if no other query failed too.
            queries = set(re.findall(r"Query (Q\d+) failed", run["error"]))
            entry = next((f for f in failures if (f["data"], f["machine"], f["engine"]) == (benchmark, machine, shown)
                          and f["error"] in run["error"] and queries == {f["query"]}), None)
            if entry is None:
                raise ValueError(f"{name}: {shown} at {run['threads']} threads failed, and no [[failure]] in published.toml says so: {run['error']}")
            if run["kept"]:
                checked_version(run["engine"], shown, run["kept"]["version"])
            failed.setdefault((loaded["table"], shown, run["threads"]), []).append((entry, run["kept"]))
        for engine, series in loaded["reports"].items():
            shown = _name(engine, loaded["commits"][engine], edition)
            table["engines"].setdefault(shown, {"version": checked_version(engine, shown, loaded["versions"][engine]), "threads": {}})
            for threads, report in series.items():
                pooled.setdefault((loaded["table"], shown, threads), []).append(report)
                disk.setdefault((loaded["table"], shown, threads), []).extend(
                    r.get("disk_read_bytes") for r in loaded["records"] if (r["engine"], r["threads"]) == (engine, threads))
    for (table, engine, threads), rounds in sorted(pooled.items(), key=lambda item: -item[0][2]):
        tables[table]["engines"][engine]["threads"][str(threads)] = _pool(rounds, disk[table, engine, threads])
    for (table, engine, threads), runs in failed.items():
        entries, kept = [entry for entry, _ in runs], [report for _, report in runs if report]
        if (table, engine, threads) in pooled:
            raise ValueError(f"{engine} at {threads} threads fails in some rounds of {table} and not in others; find out why")
        if any(entry != entries[0] for entry in entries):
            raise ValueError(f"{engine} at {threads} threads does not always fail in the same way in {table}")
        if len(kept) not in (0, len(runs)):
            raise ValueError(f"{engine} at {threads} threads has the times of its other queries in some rounds of {table} only")
        family = CONFIGURATIONS[engine].pinned if engine in CONFIGURATIONS else engine
        edition = _edition(spec, table)
        version = "" if "@" in engine else _new_version(edition) if engine in QUIXOTE else versions.get((edition["main"], family), "")
        tables[table]["engines"].setdefault(engine, {"version": version, "threads": {}})["threads"][str(threads)] = {
            "fails": entries[0]["query"], **{field: entries[0][field] for field in ("short", "error", "note")}, "rounds": len(entries),
            **({"queries_ms": _medians(kept)} if kept else {})}
    if unseen := [f"{f['engine']} at {f['query']}" for f in failures if not any(f == entry for runs in failed.values() for entry, _ in runs)]:
        raise ValueError(f"published.toml has a [[failure]] of {', '.join(unseen)}, but nothing fails like this")
    for name, table in tables.items():
        original = tables.get(f"{_place(name)}/v1", {}).get("manifest")
        if table["source_manifest"] and original and table["source_manifest"] != original:
            raise ValueError(f"the files of {name} were not made from the v1 files beside them")
        for engine, result in table["engines"].items():
            defaults = configurations_of(CONFIGURATIONS[engine].engine)[0] if engine in CONFIGURATIONS else engine
            if not any(defaults in t["engines"] for n, t in tables.items()
                       if re.split("[-/]", n)[0] == re.split("[-/]", name)[0]):
                raise ValueError(f"{name} has {engine} {result['version']}, but no suite of this benchmark has the defaults, {defaults}")
    if unused := [entry for entry in spec.get("earlier", []) if not any(_covers(entry, table) for table in tables)]:
        raise ValueError(f"published.toml has an [[earlier]] for {unused[0]['machine']}, but none of its results are there")
    for entry in spec.get("later", []):
        # Some engines at a thread count that others lack would make a table with holes.
        if arrived := sorted({n for name, table in tables.items() if name.split("/")[1] == entry["machine"] for result in table["engines"].values() for n in result["threads"] if int(n) in entry["threads"]}, key=int):
            raise ValueError(f"published.toml has a [[later]] for {entry['machine']}, but results at {', '.join(arrived)} threads are there")
        if entry["machine"] not in (m.name for m in machines) or not {*entry["threads"]} < {*next(m.threads for m in machines if m.name == entry["machine"])}:
            raise ValueError(f"a [[later]] in published.toml has to name some thread counts of a machine of this set: {entry}")
    if unknown := {*spec.get("not_in_tables", [])} - {*SHOWN}:
        raise ValueError(f"not_in_tables has {min(unknown)}, which the tables would not show")
    if lacking := _missing(tables, clients, spec, machines):
        raise ValueError("\n".join([f"The set is not complete. It lacks {len(lacking)} things:", *lacking[:40]]))
    return {"review": spec["review"], "older": spec.get("older"), "rounds": spec["rounds"], "release": spec.get("release"), "main": spec["main"], "also": spec.get("also", []),
            "later": [{"machine": e["machine"], "threads": e["threads"]} for e in spec.get("later", [])],
            "earlier": [{"machine": e["machine"], "data": e.get("data", []), "condition": e.get("condition"), "main": e["main"], "also": e.get("also", []), "release": e.get("release"), "version": e["version"]} for e in spec.get("earlier", [])],
            "not_in_tables": spec.get("not_in_tables", []),
            "machines": [m.name for m in machines], "charts": spec.get("chart", []), "clients": clients, "reads": reads, "tables": dict(sorted(tables.items()))}


def _seconds(value: float) -> str:
    return f"{value:.2f} s"


def _total(cell: dict) -> str:
    return f"failed: {cell['short']}" if "fails" in cell else _seconds(cell["total_s"])


def _milliseconds(value: float) -> str:
    return f"{value:.0f} ms" if round(value) < 1000 else f"{value / 1e3:.2f} s"


def _equal(a: dict, b: dict) -> bool:
    """Whether two totals differ by no more than the rounds of either do. A failure has a row of its own."""
    if "fails" in a or "fails" in b:
        return False
    # One round says nothing about its spread, so assume the most that we accept.
    spread = max(max(c["rounds_s"]) / min(c["rounds_s"]) - 1 if len(c["rounds_s"]) > 1 else ROUND_MARGIN for c in (a, b))
    value = a["total_s"] / b["total_s"]
    return max(value, 1 / value) - 1 <= max(spread, 0.01)


class Pages:
    """What a marker can ask for. Each method returns Markdown."""

    def __init__(self, summary: dict):
        self.summary = summary

    def _cell(self, table: str, threads: str, engine: str) -> dict:
        try:
            return self.summary["tables"][table]["engines"][engine]["threads"][str(threads)]
        except KeyError:
            raise ValueError(f"there is no result for {engine} at {threads} threads in {table}") from None

    def _time(self, table: str, threads: str, engine: str) -> dict:
        """For a sentence about a time, which a failure does not have."""
        if "fails" in (cell := self._cell(table, threads, engine)):
            raise ValueError(f"{engine} at {threads} threads fails at {cell['fails']} in {table}, so it has no time")
        return cell

    def _edition(self, place: str) -> dict | None:
        """The earlier set that the results of this place come from, if they are not from the set of the page."""
        return next((e for e in self.summary.get("earlier", []) if _covers(e, place)), None)

    def _failures(self, place: str, rows: Iterable[tuple[str, str, dict]], counts: Iterable[int | str]) -> list[str]:
        """What failed among these rows at these thread counts, in words."""
        failed: dict[tuple[str, ...], dict[str, list[str]]] = {}
        for engine, files, result in rows:
            for n in counts:
                if "fails" in (cell := result["threads"].get(str(n), {})):
                    failed.setdefault((_label(engine), cell["fails"], cell["error"], cell["note"]), {}).setdefault(files, []).append(str(n))
        lines = []
        for (label, query, error, note), where in failed.items():
            # Both file sets are in one sentence only if they fail at the same thread counts.
            for threads in dict.fromkeys(map(tuple, where.values())):
                lines += ["", f"{label} fails at {query} on {_parts(place)[1]} with {' and '.join(threads)} threads "
                              f"(files {' and '.join(f for f in where if tuple(where[f]) == threads)}): \"{error}\". {note}"]
        return lines

    def _caption(self, place: str, engines: Iterable[str], files: str = "") -> list[str]:
        """What stands above every table, so that nobody reads one condition for the other. A table with one set of files names it."""
        data, machine, condition = _parts(place)
        own_client = [_label(e) for e in dict.fromkeys(engines) if e in CONFIGURATIONS and CONFIGURATIONS[e].engine == "clickhouse"]
        note = f" {own_client[0]} starts a process for each query here too, and runs the query once untimed in it." \
            if own_client and condition == TITLES[WARM_SESSION] else ""
        read = f"`{files}` files, " if files else ""
        old = f" These results are from an earlier set, with Quixote {edition['version']}." if (edition := self._edition(place)) else ""
        return [f"**{condition}**, {data}, {read}{machine}. {MEANS[place.split('/')[2]]}{note}{old}", ""]

    def _rows(self, place: str, both: bool = False) -> list[tuple[str, str, dict]]:
        """(engine, files, result) for each engine on one machine, v1 before v2.

        An engine that takes as long with the v2 files as with the v1 files, at every thread count, has one row,
        unless the caller asks for `both`.
        """
        tables = {files: self.summary["tables"].get(f"{place}/{files}", {}).get("engines", {}) for files in ("v1", "v2")}
        rows, release = [], (self._edition(place) or self.summary)["release"]
        for shown in self._shown(SHOWN):
            for engine in (shown, f"{shown}@{release}") if shown in QUIXOTE and release else (shown,):
                if shown in TPCH_ONLY and place.startswith("clickbench"):
                    continue
                v1, v2 = (tables[files].get(engine) for files in ("v1", "v2"))
                if not v1 or not v2:
                    raise ValueError(f"there is no result for {engine} in {place}")
                same = all(_equal(cell, v2["threads"][n]) for n, cell in v1["threads"].items() if n in v2["threads"])
                rows += [(engine, "v1", v1)] + ([] if same and not both else [(engine, "v2", v2)])
        return rows

    def _shown(self, engines: Iterable[str]) -> list[str]:
        """Without those that a page names only in its text."""
        return [engine for engine in engines if engine not in self.summary["not_in_tables"]]

    def _without_v2(self, rows: list[tuple[str, str, dict]]) -> list[str]:
        """Which engines have no v2 row, because it would look like the one above it."""
        both = {engine for engine, files, _ in rows if files == "v2"}
        names = [_label(engine) for engine, *_ in rows if engine not in both]
        return ["", f"No row for `v2`, because it changes the total by no more than the rounds differ: {', '.join(names)}."] if names else []

    def threads(self, place: str) -> str:
        """Total time of each engine and file set, by thread count."""
        rows = self._rows(place)
        counts = sorted({int(n) for _, _, result in rows for n in result["threads"]}, reverse=True)
        lines = [*self._caption(place, (engine for engine, *_ in rows)),
                 "| Engine | Files | " + " | ".join(f"{n} threads" for n in counts) + " |", "| --- | --- |" + " ---: |" * len(counts)]
        for engine, files, result in rows:
            cells = [_total(self._cell(f"{place}/{files}", str(n), engine)) for n in counts]
            lines.append(f"| {_label(engine)} {result['version']}".rstrip() + f" | {files} | " + " | ".join(cells) + " |")
        return "\n".join([*lines, *self._failures(place, rows, counts), *self._without_v2(rows)])

    def queries(self, table: str, threads: str) -> str:
        """Time of every query with one set of files, one column for each engine. With both sets it would be too wide to read."""
        place, files = _place(table), table.split("/")[-1]
        rows = [row for row in self._rows(place, both=True) if row[1] == files]
        if not rows:
            raise ValueError(f"{table} does not end with a set of files, v1 or v2")
        caption = self._caption(place, (engine for engine, *_ in rows), files)
        columns = [(_label(engine), cell) for engine, *_ in rows if "queries_ms" in (cell := self._cell(table, threads, engine))]
        if not columns:
            return "\n".join([*caption, *self._failures(place, rows, [threads])])
        lines = [*caption, "| Query | " + " | ".join(name for name, _ in columns) + " |", "| --- |" + " ---: |" * len(columns)]
        lost = sorted({cell["fails"] for _, cell in columns if "fails" in cell})
        for query in sorted({*lost, *columns[0][1]["queries_ms"]}):
            lines.append(f"| {query} | " + " | ".join(_milliseconds(cell["queries_ms"][query]) if query in cell["queries_ms"] else _total(cell) for _, cell in columns) + " |")
        lines.append("| **Total** | " + " | ".join("none" if "fails" in cell else _seconds(cell["total_s"]) for _, cell in columns) + " |")
        if lost:
            # Only this total has the same queries in every column.
            lines.append(f"| **Total without {' and '.join(lost)}** | " + " | ".join(
                _seconds(sum(ms for query, ms in cell["queries_ms"].items() if query not in lost) / 1e3) for _, cell in columns) + " |")
        return "\n".join([*lines, *self._failures(place, rows, [threads])])

    def _won(self, place: str, threads: str, ours: str) -> tuple[list, dict[str, dict[str, list[str]]]]:
        """The rows, and by engine and set of files the queries at which it is the fastest.

        Of Quixote only `ours` counts, or its versions and its plans would take queries from each other.
        """
        rows = [row for row in self._rows(place, both=True) if row[0] == ours or row[0].split("@")[0] not in QUIXOTE]
        if ours not in (engine for engine, *_ in rows):
            raise ValueError(f"there is no result for {ours} in {place}")
        won: dict[str, dict[str, list[str]]] = {}
        for files in ("v1", "v2"):
            times = {engine: cell["queries_ms"] for engine, its_files, _ in rows
                     if its_files == files and "queries_ms" in (cell := self._cell(f"{place}/{files}", threads, engine))}
            for query in sorted({query for its in times.values() for query in its}):
                ran = [engine for engine in times if query in times[engine]]
                won.setdefault(min(ran, key=lambda engine: times[engine][query]), {}).setdefault(files, []).append(query)
        return rows, won

    def wins(self, table: str, threads: str, engine: str, ours: str = "quixote-sql-open") -> str:
        """At how many queries an engine is the fastest, as the table of `fastest` has it."""
        return str(len(self._won(_place(table), threads, ours)[1].get(engine, {}).get(table.split("/")[-1], [])))

    def fastest(self, place: str, threads: str, ours: str = "quixote-sql-open") -> str:
        """Which engine is the fastest at which queries, so that no total hides where another one is ahead of us."""
        rows, won = self._won(place, threads, ours)
        lines = [*self._caption(place, ()), "| Fastest engine | `v1` files | `v2` files |", "| --- | --- | --- |"]
        for engine in sorted(won, key=lambda engine: (engine != ours, -sum(map(len, won[engine].values())))):
            named = (won[engine].get(files, []) for files in ("v1", "v2"))
            # Ours are the queries that no other row names.
            lines.append(f"| {_label(engine)} | " + " | ".join(
                "0" if not queries else f"{len(queries)}, all others" if engine == ours else f"{len(queries)}: {', '.join(queries)}" for queries in named) + " |")
        return "\n".join([*lines, *self._failures(place, rows, [threads])])

    def registering(self, place: str, threads: str) -> str:
        """How much of a first run is registering the tables."""
        lines = [*self._caption(place, ()), "| Engine | Files | Total | Of which registering tables |", "| --- | --- | ---: | ---: |"]
        for engine, files, result in self._rows(place):
            cell = self._cell(f"{place}/{files}", threads, engine)
            if not {"register_s", "fails"} & set(cell):
                raise ValueError(f"{place} does not time the registering of tables")
            part = "" if "fails" in cell else _seconds(cell["register_s"])
            lines.append(f"| {_label(engine)} {result['version']}".rstrip() + f" | {files} | {_total(cell)} | {part} |")
        return "\n".join([*lines, *self._failures(place, self._rows(place), [threads])])

    def not_ready(self) -> str:
        """The machines of a set, or their thread counts, that this page does not have yet."""
        labels = [machine.label for machine in MACHINES.values() if machine.name not in self.summary["machines"]]
        labels += [f"{LABELS[e['machine']]} with {', '.join(map(str, e['threads'][:-1]))}{' and ' * (len(e['threads']) > 1)}{e['threads'][-1]} threads" for e in self.summary.get("later", [])]
        return f"Not here yet, because their results are not complete: {' and '.join(labels)}." if labels else ""

    def disk(self, place: str, threads: str) -> str:
        """What each engine read from the disk, where the files and an engine's own memory do not fit side by side."""
        span = "by all queries once" if _parts(place)[2] == TITLES[FIRST_RUN] else "in one round"
        lines = [*self._caption(place, ()), f"| Engine | Files | Total | Read from the disk {span} |", "| --- | --- | ---: | ---: |"]
        # Equal times do not mean equal reads.
        rows = self._rows(place, both=True)
        for engine, files, result in rows:
            cell = self._cell(f"{place}/{files}", threads, engine)
            if not {"disk_bytes", "fails"} & set(cell):
                raise ValueError(f"nobody recorded what {engine} read from the disk in {place}")
            read = "" if "fails" in cell else f"{cell['disk_bytes'] / 1e9:.0f} GB"
            lines.append(f"| {_label(engine)} {result['version']}".rstrip() + f" | {files} | {_total(cell)} | {read} |")
        return "\n".join([*lines, *self._failures(place, rows, [threads])])

    def settings(self, table: str, threads: str) -> str:
        """Every configuration that we measured, with its settings, what it keeps in memory and its time."""
        engines, once = self.summary["tables"][table]["engines"], False
        engines = {engine: engines[engine] for engine in self._shown(engines)}
        lines = [*self._caption(_place(table), engines, table.split("/")[-1]), "| Engine | Settings | Stays in memory between queries | Total |", "| --- | --- | --- | ---: |"]
        order = [*OURS, *CONFIGURATIONS]
        for engine, result in sorted(engines.items(), key=lambda item: (order.index(item[0].split("@")[0]), item[0])):
            if threads in result["threads"]:
                name = engine.split("@")[0]
                if name in OURS:
                    _, settings, keeps = OURS[name]
                else:
                    c = CONFIGURATIONS[name]
                    settings, keeps = f"[{c.settings}]({c.link})" if c.link else c.settings, c.keeps
                cell = result["threads"][threads]
                once |= len(cell.get("rounds_s", [])) == 1
                star = "*" if len(cell.get("rounds_s", [])) == 1 else ""
                lines.append(f"| {_label(engine)} {result['version']}".rstrip() + f" | {settings} | {keeps} | {_total(cell)}{star} |")
        return "\n".join([*lines, *self._failures(_place(table), ((e, table.split("/")[3], r) for e, r in engines.items()), [threads]), *(["", "\\* One round. All other times are medians over at least three."] if once else [])])

    def clients(self) -> str:
        """Our scripts beside the engines' own clients. A difference of more than 5% has its reason with it."""
        lines = ["| Engine | Data | Machine | Our script | Its own client | Difference |", "| --- | --- | --- | ---: | ---: | ---: |"]
        reasons = {}
        for data, engines in sorted(self.summary["clients"].items()):
            for engine, versions in ((engine, engines[engine]) for engine in self._shown(engines)):
                for version, checks in versions.items():
                    for check in checks:
                        ours, theirs = check["script_ms"], check["client_ms"]
                        lines.append(f"| {_label(engine)} {version} ({CONFIGURATIONS[engine].settings}) | {DATA[data]} | {LABELS[check['machine']]} | "
                                     f"{_seconds(ours / 1e3)} | {_seconds(theirs / 1e3)} | {ours / theirs - 1:+.1%} |")
                        if "explained" in check:
                            reasons[f"{_label(engine)}, {DATA[data].split(' SF')[0]}: {check['explained']}"] = None
        return "\n".join([*lines, *(line for reason in reasons for line in ("", reason))])

    def reads(self, data: str) -> str:
        """The most often that one query reads the footer of one file, in each condition."""
        lines = [f"{DATA[data]}. The engine reads the footer of one file at most this often in one query.", "",
                 f"| Engine | {TITLES[FIRST_RUN]} | {TITLES[WARM_SESSION]} |", "| --- | ---: | ---: |"]
        first, warm = (self.summary["reads"].get(f"{data}/{condition}", {}) for condition in (FIRST_RUN, WARM_SESSION))
        for engine in dict.fromkeys([*first, *warm]):
            settings = OURS[engine.split("@")[0]][1] if engine.split("@")[0] in OURS else CONFIGURATIONS[engine].settings
            # Nobody counts the reads of an engine that fails.
            cells = ("" if n is None else f"{n['count']} ({n['query']})" if n["count"] > 1 else str(n["count"])
                     for n in (first.get(engine), warm.get(engine)))
            lines.append(f"| {_label(engine)}, {settings} | " + " | ".join(cells) + " |")
        return "\n".join(lines)

    def sources(self) -> str:
        """Where the raw results are, and the review of the settings."""
        blob = BRANCH.replace("/tree/", "/blob/")
        return "\n".join([*(f"- [`{name}`]({BRANCH}/{name})" for name in self.summary["rounds"]),
                          *([f"- [What the older of these results are]({blob}/{self.summary['older']})"] if self.summary["older"] else []),
                          f"- [Review of the settings]({blob}/{self.summary['review']})"])

    def summary_file(self) -> str:
        """A link to the summary, in the commit of benchmark-data that the pages are made from."""
        return f"[`{SUMMARY}`]({BRANCH.split('/tree/')[0]}/blob/{self.summary['commit']}/{SUMMARY})"

    def commit(self) -> str:
        """The commits of main that these results come from. A version alone would not say what was measured."""
        named = lambda spec: " and ".join(f"[`{commit[:8]}`]({BRANCH.split('/tree/')[0]}/commit/{commit})" for commit in (spec["main"], *spec["also"]))
        text = named(self.summary)
        for entry in self.summary.get("earlier", []):
            # A machine can have results of the set before for one kind of run, for some of its data, or for everything.
            kind, files = f"{TITLES[entry['condition']].lower()}s" if entry["condition"] else "", " and ".join(DATA[d] for d in entry["data"])
            text += f", and {named(entry)} for {' of '.join(filter(None, (kind, files))) + ' on ' if kind or files else ''}{LABELS[entry['machine']]}"
        return text

    def time(self, table: str, threads: str, engine: str) -> str:
        return _seconds(self._time(table, threads, engine)["total_s"])

    def peak(self, table: str, threads: str, engine: str) -> str:
        """The largest working memory of any query."""
        if (peak := self._time(table, threads, engine).get("peak_bytes")) is None:
            raise ValueError(f"{engine} does not report its memory")
        return f"{peak / 2**30:.1f} GiB" if peak >= 2**30 else f"{peak / 2**20:.0f} MiB"

    def spread(self, place: str) -> str:
        """How far the rounds of any engine are apart, for a sentence about how far to trust a total."""
        rounds = [cell["rounds_s"] for _, _, result in self._rows(place) for cell in result["threads"].values() if "fails" not in cell]
        return f"{max(max(r) / min(r) - 1 for r in rounds):.0%}"

    def factor(self, table: str, threads: str, engine: str, other: str) -> str:
        """Only the number, for a sentence with several of them. It would claim a difference between equal times, so they are refused."""
        if not (said := self.ratio(table, threads, engine, other)).endswith(" times as long as"):
            raise ValueError(f"{engine} and {other} take about as long in {table}, so use the marker `ratio`")
        return said.removesuffix(" times as long as")

    def ratio(self, table: str, threads: str, engine: str, other: str) -> str:
        """For a sentence such as "DuckDB takes ... Quixote", on the same files. Differences that rounds show too do not count."""
        a, b = self._time(table, threads, engine), self._time(table, threads, other)
        value = a["total_s"] / b["total_s"]
        return "about as long as" if _equal(a, b) else f"{value:.2f} times as long as"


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
        failing: list[str] = []
        kind, (place, threads) = chart["kind"], chart["at"][0]
        _, machine, condition = _parts(place)
        if any(_parts(at)[2] != condition for at, _ in chart["at"]):
            raise ValueError(f"{chart['name']}: one chart cannot show both conditions")
        # The large charts say the condition in their second line.
        title = chart["title"] if kind in ("overview", "against", "runner_up") else f"{condition}: {chart['title']}"
        if kind == "totals":
            subtitle, drawn, data = "Total of all queries, lower is better", [], []
            for at, n in chart["at"]:
                failing += pages._failures(at, pages._rows(at), [n])
                rows = [row for row in pages._rows(at) if "fails" not in row[2]["threads"][str(n)]]
                data.append((f"{_parts(at)[1]}, {n} threads", [(_label(e), files, r["threads"][str(n)]["total_s"]) for e, files, r in rows]))
                drawn += [(at, row) for row in rows]
        elif kind == "overview":
            subtitle, drawn, data = chart["subtitle"], [], []
            for at, n in chart["at"]:
                rows = [row for row in pages._rows(at, both=True) if row[0] in chart["engines"]]
                failing += pages._failures(at, rows, [n])
                rows = [row for row in rows if "fails" not in row[2]["threads"][str(n)]]
                data.append((f"{_parts(at)[0]}, {len(rows[0][2]['threads'][str(n)]['queries_ms'])} queries", [(_label(e), files, r["threads"][str(n)]["total_s"]) for e, files, r in rows]))
                drawn += [(at, row) for row in rows]
        elif kind == "against":
            subtitle, drawn, data = chart["subtitle"], [], []
            for at, n in chart["at"]:
                rows = [next(row for row in pages._rows(at, both=True) if row[:2] == (engine, chart["files"])) for engine in chart["engines"]]
                cells = [pages._time(f"{at}/{chart['files']}", n, engine) for engine in chart["engines"]]
                data.append((at.split("/")[1], f"{PLACES[at.split('/')[1]]}, {n} threads", None if _equal(*cells) else tuple(cell["total_s"] for cell in cells)))
                drawn += [(at, row) for row in rows]
            if not any(times for *_, times in data):
                raise ValueError(f"{chart['name']}: {' and '.join(chart['engines'])} take about as long everywhere, so this chart cannot call one of them faster")
        elif kind == "runner_up":
            subtitle, drawn, data = chart["subtitle"], [], []
            for at, n in chart["at"]:
                rows, cells = pages._rows(at, both=True), []
                for files in ("v1", "v2"):
                    times = {row[0]: (row[2]["threads"][str(n)]["total_s"], row) for row in rows if row[1] == files and "fails" not in row[2]["threads"][str(n)]}
                    seconds, mine = times[chart["ours"]]
                    theirs, other = min((time for engine, time in times.items() if engine.split("@")[0] not in QUIXOTE), key=lambda time: time[0])
                    if theirs <= seconds or _equal(*(row[2]["threads"][str(n)] for row in (mine, other))):
                        raise ValueError(f"{chart['name']}: {other[0]} is not behind {chart['ours']} in {at}/{files} at {n} threads, so this chart cannot call it the next fastest")
                    cells.append((seconds, _label(other[0]), theirs))
                    drawn += [(at, mine), (at, other)]
                data.append((at.split("/")[1], f"{PLACES[at.split('/')[1]]}, {n} threads", _parts(at)[0], cells))
        elif kind == "scaling":
            subtitle = f"{machine}, logarithmic scales, lower is better"
            rows = pages._rows(place)
            failing = pages._failures(place, rows, sorted({int(n) for *_, r in rows for n in r["threads"]}, reverse=True))
            drawn = [(place, row) for row in rows if any("fails" not in cell for cell in row[2]["threads"].values())]
            data = [(_label(e), files, {int(n): cell["total_s"] for n, cell in r["threads"].items() if "fails" not in cell}) for _, (e, files, r) in drawn]
        else:
            subtitle = f"{machine}, {threads} threads, lower is better"
            rows = [row for row in pages._rows(place) if row[0] in chart["engines"]]
            if missing := set(chart["engines"]) - {row[0] for row in rows}:
                raise ValueError(f"{chart['name']}: the pages do not show {', '.join(sorted(missing))}")
            failing = pages._failures(place, rows, [threads])
            drawn = [(place, row) for row in rows if "fails" not in pages._cell(f"{place}/{row[1]}", threads, row[0])]
            data = [(_label(e), files, pages._cell(f"{place}/{files}", threads, e)["queries_ms"]) for _, (e, files, _) in drawn]
        if not drawn:
            raise ValueError(f"{chart['name']}: every engine of this chart failed, so there is nothing to draw")
        # A chart is often copied without the text around it. Its places can come from different sets.
        versions: dict[str, dict[str, None]] = {}
        several = len({(pages._edition(at) or summary)["main"] for at, _ in drawn}) > 1
        for at, (engine, _, result) in drawn:
            where = f"{PLACES[at.split('/')[1]]}, {_parts(at)[0]}: " if several else ""
            versions.setdefault(where, {})[f"{_label(engine)} {result['version']}".rstrip()] = None
        footer = " ".join(["Medians of all runs.", *(f"{where}{', '.join(names)}." for where, names in sorted(versions.items())), *dict.fromkeys(filter(None, failing))])
        for mode in ("light", "dark"):
            more = [tuple(map(_label, chart["engines"]))] if kind == "against" else [_label(chart["ours"])] if kind == "runner_up" else []
            drawings[f"{chart['name']}-{mode}.svg"] = getattr(draw, kind)(title, subtitle, footer, data, *more, mode)
    return drawings


def cannot_draw(engines: list[str]) -> str:
    """Why these engines do not fit into one chart, or nothing."""
    if unknown := [e for e in engines if e not in OURS and e not in CONFIGURATIONS]:
        return f"the charts do not know {', '.join(unknown)}"
    if len({_label(e).split(" with ")[0] for e in engines}) < len(engines):
        return f"a chart shows one configuration of an engine; choose from {', '.join(engines)}"
    return ""


def local_chart(directory: Path, mode: str, engines: list[str] | None = None) -> str:
    """One sweep by thread count, for whoever ran it. It says what would keep the sweep from being published."""
    clickbench = json.loads((directory / "suite.json").read_text()).get("benchmark") == "clickbench"
    loaded = (charts.load_clickbench if clickbench else charts.load_tpch)(directory, publication=False, engines=engines)
    suite, records, totals = loaded["suite"], loaded["records"], loaded["totals"]
    if problem := cannot_draw(list(totals)):
        raise ValueError(f"{directory}: {problem} (--engines)")
    for run in suite["runs"]:
        if run.get("status", "ok") != "ok" and (not engines or run["engine"] in engines):
            raise ValueError(f"{directory}: {run['engine']} at {run['threads']} threads: {run['status']} ({run.get('error')}), and the chart would "
                             "not say so; measure it again or leave it out (--engines)")
    share = charts.clickbench_other_cpu_share if clickbench else charts.other_cpu_share
    busy = [share(r) for r in records if r.get("other_busy_cpus" if clickbench else "other_cpu_s") is not None]
    rewrite = suite.get("rewrite")
    settings = {}
    for e in totals:
        used = [(report.get("settings") or {}).get("options") for report in loaded["reports"][e].values()]
        if any(options != used[0] for options in used):
            raise ValueError(f"{directory}: {e} ran with other settings at some thread counts, so one line cannot join them")
        settings[e] = OURS[e][1] if e in OURS else "settings not recorded" if used[0] is None else describe(used[0])
    footer = " ".join([
        ", ".join(f"{_label(e)} {loaded['versions'][e]} ({settings[e]})" for e in totals) + ".",
        f"Parquet {rewrite['parquet_version']} files by {rewrite['writer']}." if rewrite else "Published files.",
        f"Source {suite['source']['commit'][:10]}" + (" with uncommitted changes." if suite["source"]["dirty"] else "."),
        f"Other processes used at most {max(busy):.1%} of the cores." if len(busy) == len(records) else "Other processes were not measured."])
    title = f"{TITLES[suite['condition']]}: " + ("ClickBench" if clickbench else f"TPC-H SF {suite['data_scale']}")
    return draw.scaling(f"{title} by thread count", f"{suite['host']['cpu_model']}, logarithmic scales, lower is better", footer,
                        [(_label(engine).split(" with ")[0], "v1", times) for engine, times in totals.items()], mode)


def _git(directory: Path, *command: str) -> str:
    done = subprocess.run(["git", *command], cwd=directory, capture_output=True, text=True)
    if done.returncode:
        raise ValueError(f"git {' '.join(command)}: {done.stderr.strip()}")
    return done.stdout


def committed_summary(data: Path) -> dict:
    """The summary in a checkout of benchmark-data. It has to be committed, because the pages name its commit."""
    if changes := _git(data, "status", "--porcelain", "--", SUMMARY).strip():
        raise ValueError(f"commit {data / SUMMARY} first, with the results that it is from: {changes}")
    commit = _git(data, "log", "-1", "--format=%H", "--", SUMMARY).strip()
    if not commit:
        raise ValueError(f"{data / SUMMARY} is missing; run collect")
    return json.loads(_git(data, "show", f"{commit}:{SUMMARY}")) | {"commit": commit}


def linked_summary(pages: list[Path]) -> dict:
    """The summary that the pages link to."""
    commits = sorted({commit for page in pages for commit in LINK.findall(page.read_text())})
    if len(commits) != 1:
        raise ValueError(f"the pages have to link to {SUMMARY} in one commit, and not in {', '.join(commits) or 'none'}")
    try:
        return json.loads(_git(ROOT, "show", f"{commits[0]}:{SUMMARY}")) | {"commit": commits[0]}
    except ValueError as error:
        raise ValueError(f"{error}\nThe pages are from this commit of the branch benchmark-data. Push it, or fetch it: git fetch origin benchmark-data") from None


def update(pages: list[Path], summary: dict, *, write: bool) -> list[Path]:
    """The pages whose numbers differ from the summary. With `write`, correct them."""
    changed = {}
    if (missing := Pages(summary).not_ready()) and \
            not any(match["call"].split()[0] == "not_ready" for page in pages for match in MARKER.finditer(page.read_text())):
        raise ValueError(f"no page has the marker not_ready, so no reader would learn this: {missing}")

    def replace(match: re.Match) -> str:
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
    commands.add_parser("collect", help="Write the summary into a checkout of benchmark-data, from its results").add_argument("data", type=Path)
    accept = commands.add_parser("accept", help="Check single results as `collect` would, before a set is complete")
    accept.add_argument("directories", type=Path, nargs="+")
    commands.add_parser("write", help="Write the numbers of the committed summary into the pages").add_argument("data", type=Path)
    commands.add_parser("check", help="Fail if a page differs from the summary that it links to")
    local = commands.add_parser("local", help="Draw one sweep by thread count, next to its results")
    local.add_argument("directory", type=Path)
    local.add_argument("--engines", type=lambda names: names.split(","), help="Leave out all others")
    args = parser.parse_args()
    if args.command == "accept":
        found = sorted(path.parent for directory in args.directories for path in directory.rglob("suite.json"))
        for directory in found:
            loaded = _load(directory, {})
            if loaded["failed"]:
                raise ValueError(f"{directory} has no result for {_runs(loaded['failed'])}: {loaded['failed'][0]['error']}")
            print(f"Accepted: {loaded['table']}, {', '.join(loaded['reports'])}")
        if not found:
            parser.exit(1, "There are no results.\n")
        return
    if args.command == "local":
        for mode in ("light", "dark"):
            (args.directory / f"scaling-{mode}.svg").write_text(local_chart(args.directory, mode, args.engines))
        return
    if args.command == "collect":
        (args.data / SUMMARY).write_text(json.dumps(collect(args.data), indent=1) + "\n")
        return
    writing = args.command == "write"
    summary = committed_summary(args.data) if writing else linked_summary(PAGES)
    changed = update(PAGES, summary, write=writing)
    for name, svg in charts_of(summary).items():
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
