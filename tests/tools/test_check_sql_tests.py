"""The comparison of the tests in tests/sql with another engine finds what differs. The test program is a stand-in here, which
writes down the tests as `sqltest --list` does."""
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

pytest.importorskip("duckdb")
SCRIPT = Path(__file__).resolve().parents[2] / "scripts/check_sql_tests.py"


def compare(tmp_path, *tests, engine="duckdb", code=0):
    lines = "\n".join(json.dumps({"file": "a.test", "line": i + 1, "loop": "", "duckdb_differs": ""} | test) for i, test in enumerate(tests))
    program = tmp_path / "sqltest"
    program.write_text(f"#!{sys.executable}\nimport sys\nassert sys.argv[1:] == ['--list', 'a.test']\nprint({lines!r})\nsys.exit({code})\n")
    program.chmod(0o755)
    return subprocess.run([sys.executable, SCRIPT, engine, program, "a.test"], capture_output=True, text=True)


def query(sql, *answer, **more):
    return {"sql": sql, "rowsort": False, "answer": [list(row) for row in answer]} | more


def test_the_same_answers(tmp_path):
    result = compare(
        tmp_path,
        {"sql": "CREATE TABLE t AS SELECT * FROM (VALUES (1::BIGINT, 'a'), (2, NULL)) AS v(i, s)", "count": 2},
        query("SELECT i, s FROM t ORDER BY i DESC", ("i int64", "s utf8"), ("2", "NULL"), ("1", "a")),
        query("SELECT i FROM t", ("i int64",), ("2",), ("1",), rowsort=True),
        query("SELECT 7 AS x, [7] AS y, {'int64': 7} AS \"int64 z\"", ("x int64", "y list<item: int64>", "int64 z struct<int64: int64>"), ("7", "[7]", "{int64: 7}")),
        query("SELECT 1 / 4 AS x, 1e300 AS y, 0.1::FLOAT AS z", ("x float64", "y float64", "z float32"), ("0.25", "1e+300", "0.1")),
        {"sql": "SELECT CAST('a' AS INTEGER)", "kind": "Invalid", "error": "our own words"},
        query("SELECT 1::INTEGER AS x", ("x int32",), ("2",), duckdb_differs="A reason."))
    assert result.returncode == 0, result.stdout + result.stderr
    assert "DuckDB agrees with 6 tests in 1 files, differs in 1 that say why\n" == result.stdout


@pytest.mark.parametrize("test, message", [
    (query("SELECT 9007199254740993 AS x", ("x int64",), ("9007199254740992",)), "Row 1 is the first other one"),
    (query("SELECT 1::DOUBLE AS x", ("x float64",), ("inf",)), "Row 1 is the first other one"),
    (query("SELECT 1::BIGINT AS x", ("x int32",), ("1",)), "other names or types"),
    (query("SELECT 1 AS x", ("x int16",), ("1",)), "other names or types"),
    (query("SELECT 1 AS y", ("x int64",), ("1",)), "other names or types"),
    (query("SELECT 1 AS int32", ("int64 int64",), ("1",)), "other names or types"),
    (query("SELECT {'int32': 1} AS x", ("x struct<int64: int64>",), ("{int64: 1}",)), "other names or types"),
    (query("SELECT {'utf8': 1} AS x", ("x struct<large_utf8: int64>",), ("{large_utf8: 1}",)), "other names or types"),
    (query("SELECT 1 AS x", ("x int64",), ("1",), ("1",)), "1 rows, and 2 in the file"),
    (query("SELECT nothing", ("x int64",), ("1",)), "DuckDB fails"),
    (query("SELECT 1 AS x", ("x int64",), ("1",), duckdb_differs="A reason."), "leave out `skipif duckdb`"),
    ({"sql": "CREATE TABLE t AS SELECT 1", "count": 2}, "DuckDB changes 1 rows and not 2"),
    ({"sql": "SELECT 1", "kind": "Invalid", "error": "x"}, "DuckDB does not fail"),
])
def test_a_difference_fails(tmp_path, test, message):
    result = compare(tmp_path, test)
    assert result.returncode == 1 and message in result.stdout, result.stdout + result.stderr


@pytest.mark.parametrize("engine", ["duckdb", "quixote"])
def test_values_at_the_limits_and_odd_names(tmp_path, engine):
    if engine == "quixote":
        pytest.importorskip("quixote")
    result = compare(
        tmp_path,
        query("SELECT 100000008::FLOAT AS a, 1e11::FLOAT AS b, 3.4028235e38::FLOAT AS c, -3.4028235e38::FLOAT AS d, 1e16::DOUBLE AS e",
              ("a float32", "b float32", "c float32", "d float32", "e float64"), ("100000010.0", "100000000000.0", "3.4028235e+38", "-3.4028235e+38", "1e+16")),
        query("SELECT {'a  b': 1, 'c\"d': 2} AS s", ('s "struct<a  b: int64, c\\"d: int64>"',), ('{"a  b": 1, "c\\"d": 2}',)), engine=engine)
    assert result.returncode == 0, result.stdout + result.stderr


def test_a_query_without_an_answer_is_not_for_this_folder(tmp_path):
    result = compare(tmp_path, {"sql": "SELECT 1 AS x", "same": True, "rowsort": True, "answer": []})
    assert result.returncode == 1 and "Give this query an answer" in result.stdout


def test_tables_can_come_from_parquet_files(tmp_path, monkeypatch):
    pytest.importorskip("quixote")
    if not os.getenv("QUIXOTE_TEST_PARQUET"):
        pytest.skip("requires Parquet")
    folder = tmp_path / "it's a folder"
    folder.mkdir()
    for name in ("TMPDIR", "TEMP", "TMP"):
        monkeypatch.setenv(name, str(folder))
    tests = [
        {"sql": "CREATE TABLE t AS SELECT * FROM (VALUES (1, 12.50::DECIMAL(12, 2)), (2, NULL)) AS v(i, d)", "count": 2},
        {"sql": "CREATE VIEW w AS SELECT d FROM t"}, {"sql": "CREATE TEMP TABLE w AS SELECT 5 AS x"},
        # The second session reads files, and the first one still changes its tables.
        query("SELECT i, d FROM t ORDER BY i", ("i int64", "d decimal128(12, 2)"), ("1", "12.50"), ("2", "NULL")),
        query("SELECT (SELECT max(d) FROM main.w) AS a, (SELECT x FROM w) AS b", ("a decimal128(12, 2)", "b int64"), ("12.50", "5")),
        {"sql": "INSERT INTO t VALUES (3, 7)", "count": 1},
        query("SELECT count(*) AS n, sum(i) AS s FROM t", ("n int64", "s int64"), ("3", "6")),
        {"sql": "SELECT ('x' || i)::INTEGER FROM t", "kind": "Invalid", "error": "cannot be converted to int32"}]
    right = compare(tmp_path, *tests, engine="quixote-parquet")
    assert right.returncode == 0 and right.stdout.count("agrees with 8 tests") == 4, right.stdout + right.stderr
    wrong = compare(tmp_path, *tests[:-1], tests[-1] | {"kind": "Type"}, query("SELECT max(i) AS m FROM t", ("m int64",), ("2",)), engine="quixote-parquet")
    assert wrong.returncode == 1 and "another error" in wrong.stdout and wrong.stdout.count("and differs in 2") == 4, wrong.stdout + wrong.stderr


def test_tables_can_come_in_other_arrow_layouts(tmp_path):
    pytest.importorskip("quixote")
    rows = ", ".join(f"({i}, {'NULL' if i % 5 == 2 else repr('text ' + str(i % 4))}, [{i}, NULL], {i % 3 == 0})" for i in range(30))
    tests = [
        {"sql": f"CREATE TABLE t AS SELECT * FROM (VALUES {rows}) AS v(i, s, l, b)", "count": 30},
        query("SELECT s, count(*) AS n, sum(i) AS i, count(*) FILTER (WHERE b) AS b FROM t GROUP BY s ORDER BY s", ("s utf8", "n int64", "i int64", "b int64"),
              ("text 0", "7", "100", "2"), ("text 1", "7", "103", "2"), ("text 2", "5", "74", "2"), ("text 3", "5", "71", "2"), ("NULL", "6", "87", "2")),
        query("SELECT l FROM t WHERE i = 29", ("l list<item: int64>",), ("[29, NULL]",)),
        {"sql": "SELECT l::INTEGER FROM t", "kind": "Type", "error": "cannot cast list<item: int64> to int32"}]
    right = compare(tmp_path, *tests, engine="quixote-arrow")
    assert right.returncode == 0 and right.stdout.count("agrees with 4 tests") == 3, right.stdout + right.stderr
    wrong = compare(tmp_path, *tests[:-1], query("SELECT count(s) AS n FROM t", ("n int64",), ("30",)), engine="quixote-arrow")
    assert wrong.returncode == 1 and wrong.stdout.count("and differs in 1") == 3, wrong.stdout + wrong.stderr


def test_the_layouts_are_unusual_and_hold_the_same_values():
    pa = pytest.importorskip("pyarrow")
    sys.path.insert(0, str(SCRIPT.parent))
    from check_sql_tests import coded, later, wide
    texts = pa.array(["a", None, None, "b", "a"])
    for values in (texts, pa.array([1, None, 3]), pa.array([True, None, False]), pa.array([[1], None, []])):
        moved = later(values)
        moved.validate(full=True)
        assert moved.offset == 3 and moved.to_pylist() == values.to_pylist()
        assert pa.types.is_nested(values.type) or all(b.address % 2 for b in moved.buffers() if b)
    places = coded(texts)
    assert places.to_pylist() == texts.to_pylist() and None in places.dictionary.to_pylist() and places.indices.null_count == 1
    assert wide(pa.struct([("x", pa.list_(pa.string()))])) == pa.struct([("x", pa.large_list(pa.large_string()))])


def test_the_package_has_types_that_duckdb_does_not_have(tmp_path):
    pytest.importorskip("quixote")
    names, values = ("a large_utf8", "b large_binary", "c date64", "d date64"), ("x", "0x78", "2024-02-29", "1969-12-31")
    # Whole days only: Arrow does not take others.
    sql = "SELECT 'x'::LARGE_VARCHAR AS a, 'x'::LARGE_BINARY AS b, DATE '2024-02-29'::DATE64 AS c, DATE '1969-12-31'::DATE64 AS d"
    assert compare(tmp_path, query(sql, names, values), engine="quixote").returncode == 0
    assert compare(tmp_path, query(sql, ("a utf8", "b binary", "c date32", "d date32"), values), engine="quixote").returncode == 1


def test_a_list_that_ends_early_fails(tmp_path):
    good = query("SELECT 1 AS x", ("x int64",), ("1",))
    assert compare(tmp_path, good).returncode == 0
    assert compare(tmp_path, good, code=1).returncode != 0


@pytest.mark.parametrize("error, right", [
    ({"kind": "Invalid", "error": "cannot be converted to int32"}, True),
    ({"kind": "Type", "error": "cannot be converted to int32"}, False),
    ({"kind": "Invalid", "error": "cannot be converted to int64"}, False),
])
def test_the_package_has_to_fail_in_the_same_way(tmp_path, error, right):
    pytest.importorskip("quixote")
    result = compare(tmp_path, {"sql": "SELECT CAST('a' AS INTEGER)"} | error, engine="quixote")
    assert (result.returncode == 0) == right and ("another error" in result.stdout) != right, result.stdout + result.stderr
