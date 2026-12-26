"""`first` and `last` with an order take one row among several with equal keys by its place in the source, however many threads
read it. After a join, a grouping or a union no place is promised, so nothing here tests one."""
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

needs_parquet = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component not selected")
ROWS = [{"g": n * 7 % 5, "t": None if n % 11 == 3 else n // 40, "v": n, "s": f"row {n}", "f": float(n), "u": n % 3} for n in range(240)]
SQL = """SELECT g, first(v ORDER BY t) AS a, last(v ORDER BY t) AS b, first(s ORDER BY t) AS c, last(s ORDER BY t) AS d,
  first(v ORDER BY t DESC NULLS FIRST) AS e, last(v ORDER BY t NULLS FIRST) AS f, last(v ORDER BY u, t) AS h, first(f ORDER BY u) AS i,
  arg_max(v, t) AS j, arg_min(s, t) AS k, last(v ORDER BY t) FILTER (WHERE v % 2 = 0) AS l FROM {source} GROUP BY g ORDER BY g"""


def least(rows, value, *keys, latest=False, nulls_first=False, descending=False, skip_nulls=False):
    """The value in the first row by the keys, or in the last one. Among equal rows the place decides."""
    def rank(row):
        return [((row[k] is None) != nulls_first, 0 if row[k] is None else -row[k] if descending else row[k]) for k in keys]
    rows = [r for r in rows if not (skip_nulls and r[keys[0]] is None)]
    if latest:
        rows = rows[::-1]
        return max(rows, key=rank)[value] if rows else None
    return min(rows, key=rank)[value] if rows else None


def expected(rows):
    result = []
    for g in sorted({r["g"] for r in rows}):
        own = [r for r in rows if r["g"] == g]
        result.append({
            "g": g, "a": least(own, "v", "t"), "b": least(own, "v", "t", latest=True), "c": least(own, "s", "t"), "d": least(own, "s", "t", latest=True),
            "e": least(own, "v", "t", descending=True, nulls_first=True), "f": least(own, "v", "t", latest=True, nulls_first=True),
            "h": least(own, "v", "u", "t", latest=True), "i": least(own, "f", "u"),
            "j": least(own, "v", "t", descending=True, skip_nulls=True), "k": least(own, "s", "t", skip_nulls=True),
            "l": least([r for r in own if r["v"] % 2 == 0], "v", "t", latest=True)})
    return result


@pytest.fixture(scope="module")
def paths(tmp_path_factory):
    folder = tmp_path_factory.mktemp("ties")
    for file in range(3):
        pq.write_table(pa.Table.from_pylist(ROWS[file * 80:file * 80 + 80]), folder / f"{file}.parquet", row_group_size=6)
    return sorted(folder.glob("*.parquet"))


@needs_parquet
@pytest.mark.parametrize("threads", [1, 8, 32])
def test_rows_of_files(paths, threads):
    session = qe.Session(qe.Runtime(cpu_threads=threads))
    session.register("t", paths)
    sources = {"t": ROWS, "(SELECT * FROM t WHERE v % 7 < 3)": [r for r in ROWS if r["v"] % 7 < 3],
               "(SELECT g, t, v + 0 AS v, s, f, u FROM t WHERE u + 1 > 1)": [r for r in ROWS if r["u"]],
               "(SELECT * FROM t LIMIT 100 OFFSET 30)": ROWS[30:130]}
    for source, rows in sources.items():
        for _ in range(3):
            assert session.sql(SQL.format(source=source)).collect().to_arrow().to_pylist() == expected(rows), source


@pytest.mark.parametrize("threads", [1, 8])
def test_rows_of_a_table_and_of_a_stream(threads):
    session = qe.Session(qe.Runtime(cpu_threads=threads))
    table = pa.Table.from_batches(pa.Table.from_pylist(ROWS).to_batches(max_chunksize=7))
    session.register("t", table)
    for _ in range(3):
        assert session.sql(SQL.format(source="t")).collect().to_arrow().to_pylist() == expected(ROWS)
        assert session.sql(SQL.format(source="(SELECT * FROM t WHERE v % 7 < 3)")).collect().to_arrow().to_pylist() == expected([r for r in ROWS if r["v"] % 7 < 3])
        rows = session.from_arrow(table).group_by(["g"], [qe.col("v").first(order_by="t").alias("a"), qe.col("s").first(order_by="t").alias("c")])
        assert rows.sort("g").collect().to_arrow().to_pylist() == [{k: r[k] for k in ("g", "a", "c")} for r in expected(ROWS)]


@pytest.mark.parametrize("threads", [1, 8])
def test_groups_that_spill(tmp_path, threads):
    """Long texts, so that few rows are too many for the limit."""
    rows = [{"g": n % 60, "t": n // 200, "s": f"{n} " + "x" * 9000} for n in range(400)]
    table = pa.Table.from_batches(pa.Table.from_pylist(rows).to_batches(max_chunksize=8))
    runtime = qe.Runtime(cpu_threads=threads, spill_directory=os.path.realpath(tmp_path))
    session = qe.Session(runtime, query_memory_limit="3 MiB")
    session.register("t", table)
    result = session.sql("SELECT g, first(s ORDER BY t) AS a, last(s ORDER BY t) AS b FROM t GROUP BY g").collect().to_arrow().to_pylist()
    assert {r["g"]: (int(r["a"].split()[0]), int(r["b"].split()[0])) for r in result} == {
        g: (g, max(n for n in range(400) if n % 60 == g)) for g in range(60)}
    assert runtime.stats()["total_spilled_bytes"] > 0


@needs_parquet
def test_without_groups(paths):
    session = qe.Session(qe.Runtime(cpu_threads=8))
    session.register("t", paths)
    for _ in range(5):
        result = session.sql("SELECT first(v ORDER BY u) AS a, last(v ORDER BY u) AS b, last(s ORDER BY u) AS c FROM t").collect().to_arrow().to_pylist()
        assert result == [{"a": 0, "b": 239, "c": "row 239"}]
