"""How we run the engines' own clients, with small stand-ins for the real programs."""
import argparse
import json
import os
from pathlib import Path
import sys

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

pa = pytest.importorskip("pyarrow")

from benchmarks import bench_client, clients  # noqa: E402
from benchmarks.engines import CONFIGURATIONS  # noqa: E402
from benchmarks.tpch import suite  # noqa: E402

posix = pytest.mark.skipif(sys.platform == "win32", reason="needs an executable script")

CLICKHOUSE = """#!{python}
import re, sys
import pyarrow as pa
script = open(sys.argv[sys.argv.index("--queries-file") + 1]).read()
# The answer shows the settings that arrived.
answer = pa.table({{"n": [int(re.search("max_threads = (\\d+), join_use_nulls = 1", script)[1])]}})
for number, statement in enumerate(script.splitlines()):
    if "broken" in statement:
        sys.exit("Code: 62. DB::Exception: Syntax error")
    if target := re.search("INTO OUTFILE '([^']+)'", statement):
        with pa.OSFile(target[1], "wb") as f, pa.ipc.new_file(f, answer.schema) as w:
            w.write_table(answer)
    if "silent" not in statement:
        print(f"{{number}}.125", file=sys.stderr)
"""


@pytest.fixture
def clickhouse(tmp_path: Path) -> clients.ClickHouse:
    path = tmp_path / "clickhouse"
    path.write_text(CLICKHOUSE.format(python=sys.executable))
    os.chmod(path, 0o755)
    return clients.ClickHouse({"a": "/data/a.parquet", "b": "/data/b.parquet"}, 7, {"join_use_nulls": "1"}, path)


@posix
def test_times_belong_to_the_runs_after_the_checked_answer(clickhouse: clients.ClickHouse):
    answer, times = clickhouse.measure("SELECT 7 AS n", runs=2)
    assert answer.to_pydict() == {"n": [7]}
    # Statements 0 and 1 create the views and 2 saves the answer.
    assert times == [3125.0, 4125.0]


@posix
def test_a_failed_or_untimed_statement_is_an_error(clickhouse: clients.ClickHouse):
    with pytest.raises(RuntimeError, match="Syntax error"):
        clickhouse.measure("SELECT broken", runs=1)
    with pytest.raises(RuntimeError, match="clickhouse failed"):
        clickhouse.measure("SELECT silent", runs=1)


def _report(engine: str, **milliseconds: float) -> dict:
    return {"condition": "warm-session", "engine": engine, "threads": 8, "version": "1",
            "queries": [{"query": query, "status": "pass", "median_ms": ms} for query, ms in milliseconds.items()]}


STAND_IN = """#!{python}
import json, os, sys
script = open(sys.argv[-1]).read() if "-f" in sys.argv else sys.stdin.read()
json.dump([sys.argv[1:], script, os.environ.get("TOKIO_WORKER_THREADS")], open({record!r}, "w"))
for _ in range({times}): print({line!r})
"""


@posix
@pytest.mark.parametrize("client, line, times, arguments", [
    (clients.DuckDB, "Run Time (s): real 0.250 user 1.0 sys 0.1", 3, ["-no-init", "-no-agent", "-bail"]),
    (clients.DataFusion, "Elapsed 0.250 seconds.", 3 + 3, ["--maxrows", "0", "-f"]),  # It also times the three setup statements.
])
def test_a_client_gets_our_settings_and_nothing_from_the_users_home(tmp_path: Path, client, line: str, times: int, arguments: list[str]):
    path, record = tmp_path / client.program, tmp_path / "record.json"
    path.write_text(STAND_IN.format(python=sys.executable, record=str(record), times=times, line=line))
    os.chmod(path, 0o755)
    _, measured = client({"a": "/data/a.parquet"}, 7, {"some.option": "'4G'"}, path).measure("SELECT 1", runs=2)
    assert measured == [250.0, 250.0]
    got, script, workers = json.loads(record.read_text())
    assert got[:len(arguments)] == arguments
    assert "SET some.option = '4G';" in script and "/data/a.parquet" in script and script.count("SELECT 1") == 3
    assert f"{'threads' if client is clients.DuckDB else 'target_partitions'} = 7;" in script
    assert client is clients.DuckDB or workers == "7"


def test_answers_that_went_through_a_file_are_compared_as_usual():
    expected = pa.table({"total": pa.array([12], pa.decimal128(38, 0)), "name": ["x"]})
    identity = lambda actual, _expected: actual
    # DuckDB writes a 128-bit integer as a double.
    actual = bench_client.normalize(pa.table({"total": [12.0], "name": ["x"]}), expected, identity)
    assert actual.schema.field("total").type == pa.decimal128(38, 0) and actual.to_pylist() == expected.to_pylist()
    # DataFusion writes no file for an empty answer.
    assert bench_client.normalize(pa.table({}), expected, identity).schema == expected.schema


@pytest.mark.parametrize("ours, client, message", [
    ({"version": "2"}, {}, "our script runs version 2, but the client is 1"),
    ({"settings": {"library": "1.2"}}, {}, "our script runs version 1.2, but the client is 1"),
    ({"queries": [{"query": "Q01", "status": "fail"}]}, {}, "a query failed"),
    ({}, {"queries": [{"query": "Q01", "status": "pass", "median_ms": 0.0}]}, "no time at all"),
])
def test_some_runs_cannot_be_compared(ours: dict, client: dict, message: str):
    with pytest.raises(ValueError, match=message):
        bench_client.compare("tpch", {**_report("duckdb", Q01=1.0), **ours}, {**_report("duckdb-client", Q01=1.0), **client})


@pytest.mark.parametrize("ours, ok, slow", [
    ({"Q01": 1000.0, "Q02": 200.0, "Q03": 10.0}, True, []),
    ({"Q01": 1040.0, "Q02": 200.0, "Q03": 10.0}, True, []),
    ({"Q01": 1100.0, "Q02": 200.0, "Q03": 10.0}, False, []),  # 8% slower in total.
    ({"Q01": 900.0, "Q02": 280.0, "Q03": 10.0}, False, ["Q02"]),  # Faster in total, but not in Q02.
    ({"Q01": 1000.0, "Q02": 200.0, "Q03": 40.0}, True, []),  # Too short to judge.
])
def test_our_script_may_not_be_slower_than_the_client(ours: dict, ok: bool, slow: list[str]):
    result = bench_client.compare("tpch", _report("duckdb", **ours), _report("duckdb-client", Q01=1000.0, Q02=200.0, Q03=10.0))
    assert (result["ok"], result["slow_queries"]) == (ok, slow)


@pytest.mark.parametrize("benchmark, version, ours_ms, ok, explained", [
    ("clickbench", "1", 1060.0, True, True),
    ("clickbench", "1", 1080.0, False, True),  # Something new came on top.
    ("clickbench", "2", 1060.0, False, False),  # Another version has to be explained again.
    ("tpch", "1", 1060.0, False, False),
    ("clickbench", "1", 1040.0, True, False),  # Within the usual limit, so there is nothing to explain.
])
def test_an_alarm_can_be_explained_for_one_version_and_suite(monkeypatch, benchmark: str, version: str, ours_ms: float, ok: bool, explained: bool):
    monkeypatch.setattr(bench_client, "EXPLAINED", {("clickbench", "datafusion", "1"): bench_client.Explanation(
        script_s=1.06, client_s=1.0, plain_s=1.07, where="here", why="", limit=0.07)})
    ours, client = ({**_report(engine, Q01=ms), "version": version} for engine, ms in (("datafusion", ours_ms), ("client", 1000.0)))
    result = bench_client.compare(benchmark, ours, client)
    assert (result["ok"], "plain package 1.07 s" in result.get("explained", "")) == (ok, explained)


@pytest.mark.parametrize("ours_ms, known, asks", [(960.0, False, False), (900.0, False, True), (900.0, True, False)])
def test_a_client_that_is_much_slower_raises_a_question_and_no_alarm(monkeypatch, ours_ms: float, known: bool, asks: bool):
    monkeypatch.setattr(bench_client, "EXPLAINED", {("tpch", "datafusion", "1"): bench_client.Explanation(
        script_s=0.9, client_s=1.0, plain_s=0.9, where="here", why="")} if known else {})
    result = bench_client.compare("tpch", _report("datafusion", Q01=ours_ms), _report("client", Q01=1000.0))
    assert result["ok"] and ("why is the client" in result.get("question", "")) == asks and ("explained" in result) == known


def test_every_explanation_rests_on_a_run_without_our_script():
    for (_, engine, _), e in bench_client.EXPLAINED.items():
        assert engine in bench_client.PLAIN
        # The package alone takes as long as our script, and the limit leaves little room above what we saw.
        assert abs(e.plain_s / e.script_s - 1) < 0.03 and e.script_s / e.client_s - 1 < e.limit
        assert e.limit <= max(bench_client.TOTAL_MARGIN, e.script_s / e.client_s - 1 + 0.02)


def test_a_suite_names_the_engines_that_our_scripts_slow_down(tmp_path: Path, monkeypatch):
    client_ms = {"duckdb": 1000.0, "datafusion": 800.0}
    for engine in ("duckdb", "duckdb-dev", "datafusion", "chdb"):
        (tmp_path / f"{engine}-8t-warm-session.json").write_text(json.dumps(_report(engine, Q01=1000.0)))

    def run(cmd: list[str], env: dict, timeout: float | None, pass_fds: tuple = ()) -> bool:
        engine, out = (cmd[cmd.index(option) + 1] for option in ("--configuration", "--out"))
        path = suite.REPO_ROOT / out
        path.parent.mkdir(exist_ok=True)
        path.write_text(json.dumps(_report(f"{engine}-client", Q01=client_ms.pop(engine))))
        return True

    monkeypatch.setattr(suite, "run_engine", run)
    monkeypatch.setattr(suite, "wait_until_quiet", lambda *_: None)
    args = argparse.Namespace(condition="warm-session", out_dir=tmp_path, data_dir=tmp_path, runs=3, queries=None, numa_node=0, lock=None,
                              max_background_cpus=None, settle_timeout=1.0)
    manifest: dict = {}
    # The second time, a resumed suite runs no client again. One engine timed out and has no result, and a development build has no client.
    for _ in range(2):
        assert suite.check_clients("tpch", ["duckdb", "duckdb-metadata-cache", "duckdb-dev", "datafusion", "chdb"], 8, args, [], manifest, lambda: None) == [
            "datafusion"]
    assert manifest["client_checks"]["datafusion"]["slower"] == 0.25
    assert set(manifest["client_checks"]) == {"duckdb", "datafusion"}
