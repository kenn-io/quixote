"""What the comparison of single SQL statements reports, and when it refuses to."""
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from benchmarks import compare_sql  # noqa: E402


def test_a_comment_names_each_statement():
    text = "\n-- first one\nSELECT 1\nFROM a;\n\n-- second\nSELECT 2 -- not a name\nFROM b\n"
    assert compare_sql.read_statements(text) == {
        "first one": "SELECT 1\nFROM a", "second": "SELECT 2 -- not a name\nFROM b"}


@pytest.mark.parametrize("text", ["", "SELECT 1", "SELECT 1;\n-- a\nSELECT 2", "-- a\nSELECT 1;\n-- a\nSELECT 2;",
                                  "-- a\n-- b\nSELECT 1", "--\nSELECT 1"])
def test_a_statement_without_a_name_of_its_own_is_refused(text):
    with pytest.raises(ValueError):
        compare_sql.read_statements(text)


def test_a_folder_names_its_tables(tmp_path):
    for file in ("tables/orders.parquet", "tables/hits/a/0.parquet", "tables/notes.txt", "golden/q1.parquet"):
        (tmp_path / file).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / file).touch()
    root = tmp_path.resolve() / "tables"
    assert compare_sql.find_tables(tmp_path) == {
        "hits": f"{root}/hits/**/*.parquet", "orders": f"{root}/orders.parquet"}
    assert list(compare_sql.find_tables(tmp_path / "golden")) == ["q1"]
    (tmp_path / "empty").mkdir()
    with pytest.raises(FileNotFoundError):
        compare_sql.find_tables(tmp_path / "empty")


def test_overlapping_ranges_are_equal():
    fast = compare_sql.spread([[10, 11, 90], [12, 12, 12], [9, 10, 10]])
    assert fast == (11, 10, 12)
    assert compare_sql.ratio(fast, compare_sql.spread([[12], [20], [21]])) == "equal"
    assert compare_sql.ratio(fast, compare_sql.spread([[22], [20], [44]])) == "0.50"


def test_answers_must_agree():
    answer = pa.table({"g": [1, 2], "x": [0.5, None]})
    compare_sql.check_answer("q", pa.table({"a": [2, 1], "b": [None, 0.5 + 1e-12]}), answer)
    for other in (pa.table({"g": [1, 2], "x": [0.5, 1.0]}), pa.table({"g": [1], "x": [0.5]}), pa.table({"g": [1, 2]})):
        with pytest.raises(ValueError, match="q: the answers differ"):
            compare_sql.check_answer("q", other, answer)


@pytest.mark.parametrize("actual, expected, agree", [
    # Each number is close to its neighbor, so the first close one is not always the right one.
    ([0, 7.5e-8, 1.5e-7], [7.5e-8, 1.5e-7, 0], True),
    ([0, 7.5e-8, 1.5e-7, 2.25e-7], [1e-8, 1.4e-7, 8e-8, 2.2e-7], True),
    # The two equal numbers must not be paired with each other here.
    ([0, 7.5e-8], [7.5e-8, 1.5e-7], True),
    ([0, 0, 1.5e-7], [0, 1.5e-7, 1.5e-7], False),
    ([1, 1, 2], [1, 2, 2], False),
    ([float("nan"), None, 1], [1, float("nan"), None], True),
])
def test_close_numbers_agree_in_any_order(actual, expected, agree):
    actual, expected = (pa.table({"x": pa.array(x, pa.float64())}) for x in (actual, expected))
    if agree:
        return compare_sql.check_answer("q", actual, expected)
    with pytest.raises(ValueError, match="the answers differ"):
        compare_sql.check_answer("q", actual, expected)


def test_answers_with_nested_values_are_refused():
    compare_sql.require_plain("q", pa.table({"g": [1], "s": ["a"]}))
    for nested in ([[1, 2]], [{"a": 1}]):
        with pytest.raises(ValueError, match="q: column n is a "):
            compare_sql.require_plain("q", pa.table({"g": [1], "n": nested}))


def test_a_limit_that_cannot_be_measured_is_refused(tmp_path, monkeypatch, capsys):
    (tmp_path / "statements.sql").write_text("-- one\nSELECT 1\n")
    monkeypatch.setattr(compare_sql, "busy_cpu_seconds", lambda cpus: None)  # As on macOS.
    monkeypatch.setattr(sys, "argv", ["compare_sql.py", str(tmp_path / "statements.sql"), "--files", f"v1={tmp_path}",
                                      "--threads", "1", "--max-background-cpus", "1", "--out", str(tmp_path / "out.json")])
    with pytest.raises(SystemExit):
        compare_sql.main()
    assert "--max-background-cpus needs /proc/stat" in capsys.readouterr().err


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="needs a build with Parquet")
def test_engines_take_turns_on_every_folder(tmp_path):
    for folder, version in (("old", "1.0"), ("new", "2.6")):
        (tmp_path / folder / "sales").mkdir(parents=True)
        pq.write_table(pa.table({"code": ["2026", "26", "x"]}), tmp_path / folder / "codes.parquet", version=version)
        for part in range(2):
            pq.write_table(pa.table({"region": [part, part, 7], "amount": [1.5, 2.5, 4.0]}),
                           tmp_path / folder / "sales" / f"{part}.parquet", version=version)
    (tmp_path / "statements.sql").write_text(
        "-- sum by region\nSELECT region, sum(amount) AS s FROM sales GROUP BY region;\n"
        "-- four digits\nSELECT count(*) FROM codes WHERE regexp_matches(code, '^[0-9]{4}$')\n")
    command = [sys.executable, "benchmarks/compare_sql.py", str(tmp_path / "statements.sql"),
               "--files", f"old={tmp_path / 'old'}", "--files", f"new={tmp_path / 'new'}",
               "--threads", "1", "--runs", "1", "--quixote-revision", "test", "--out", str(tmp_path / "out.json")]
    temporary = tmp_path / "temporary"
    done = subprocess.run(command, cwd=REPO_ROOT, capture_output=True, text=True, env={**os.environ, "TMPDIR": str(temporary)})
    assert done.returncode == 0, done.stderr
    assert not any(temporary.iterdir())  # Made there, and nothing is left behind.
    record = json.loads((tmp_path / "out.json").read_text())
    assert [(r["round"], r["files"], r["engine"]) for r in record["rounds"]][:6] == [
        (1, "old", "Quixote"), (1, "old", "DuckDB"), (1, "new", "Quixote"), (1, "new", "DuckDB"),
        (2, "old", "DuckDB"), (2, "old", "Quixote")]
    assert len(record["rounds"]) == 12
    rows = [line.split(" | ")[:2] for line in done.stdout.splitlines() if line.startswith("| ")][2:]
    assert rows == [["| sum by region", "old"], ["| sum by region", "new"], ["| four digits", "old"], ["| four digits", "new"]]
    assert "parquet_metadata_cache = true" in done.stdout
    # The version and hash are those of the loaded binary. A revision is only what the caller says.
    loaded = next(r for r in record["rounds"] if r["engine"] == "Quixote")
    ran = f"- Quixote {loaded['version']}, binary {loaded['binary']}"
    assert f"{ran}, stated to be test, with" in done.stdout
    assert f"{ran}, with" in compare_sql.markdown({**record, "quixote_revision": None})
    unknown = json.loads((tmp_path / "out.json").read_text().replace('"read_from_disk": 0', '"read_from_disk": null'))
    assert "does not say what a process reads" in compare_sql.markdown(unknown)
