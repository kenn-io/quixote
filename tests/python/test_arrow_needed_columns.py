# SPDX-License-Identifier: MIT
"""A query that brings an Arrow table along imports only the columns that it reads. The others are neither checked nor
converted, and nothing of them can get out. A registered table is imported and checked as a whole."""
import gc
import struct
import weakref

import polars
import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime

FALLING = pa.py_buffer(struct.pack("=4i", 0, 3, 2, 4))


def _damaged(kind):
    text = pa.Array.from_buffers(pa.string(), 3, [None, FALLING, pa.py_buffer(b"abcd")])
    if kind == "text":
        return text
    if kind == "struct":
        return pa.StructArray.from_arrays([text], ["s"])
    if kind == "list":
        return pa.Array.from_buffers(pa.list_(pa.int32()), 3, [None, FALLING], children=[pa.array([1, 2, 3, 4], pa.int32())])
    return pa.DictionaryArray.from_arrays(pa.array([0, 9, 1], pa.int8()), pa.array(["a", "b"]), safe=False)


@pytest.mark.parametrize("kind, message", [("text", "descending"), ("list", "descending"), ("struct", "descending"), ("dictionary", "out of range")])
@pytest.mark.parametrize("source", ["table", "reader"])
def test_damage_is_found_in_the_columns_that_a_query_reads(kind, message, source):
    column = _damaged(kind)
    good = pa.record_batch({"k": [1, 2, 3], "bad": pa.array([None] * 3, column.type), "n": [1, 1, 1]})
    table = pa.Table.from_batches([good, pa.record_batch({"k": [4, 5, 6], "bad": column, "n": [2, 2, 2]})])
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        def ask(query):
            tables = {"t": table if source == "table" else table.to_reader()}
            return pa.table(session.sql(query, tables=tables).collect()).to_pylist()

        assert ask("SELECT sum(k) AS a, max(n) AS b FROM t") == [{"a": 21, "b": 2}]
        assert ask("SELECT count(*) AS a FROM t") == [{"a": 6}]
        # A statement before this one has not made the column any better.
        for query in ("SELECT bad FROM t", "SELECT * FROM t", "SELECT count(bad) FROM t", "SELECT k FROM t WHERE bad IS NOT NULL",
                      "SELECT a.k FROM t a JOIN t b ON a.k = b.k WHERE b.bad IS NULL", "SELECT k FROM (SELECT * FROM t) WHERE bad IS NOT NULL"):
            with pytest.raises(ValueError, match=message):
                ask(query)
        assert ask("SELECT min(k) AS a FROM t") == [{"a": 1}]
        with pytest.raises(ValueError, match=message):
            session.from_arrow(table if source == "table" else table.to_reader()).collect()
        with pytest.raises(ValueError, match=message):
            session.register("t", table if source == "table" else table.to_reader())
    assert runtime.stats()["working_live_bytes"] == 0


def _wide():
    n = 700
    table = pa.table({
        "id": pa.array(range(n), pa.int64()),
        "text": [None if i % 7 == 0 else f"é{i}" for i in range(n)],
        "view": pa.array([f"a longer text {i}" if i % 3 else "x" for i in range(n)], pa.string_view()),
        "code": pa.array([("a", "b", None)[i % 3] for i in range(n)]).dictionary_encode(),
        "items": pa.array([None if i % 5 == 0 else [f"{i}"] * (i % 3) for i in range(n)], pa.list_(pa.string())),
        "pair": pa.array([{"x": i, "y": f"{i % 9}"} for i in range(n)], pa.struct([("x", pa.int32()), ("y", pa.string())])),
        "flag": pa.array([i % 2 == 0 for i in range(n)]),
        "id2": pa.array([i // 2 for i in range(n)], pa.int32()),
    })
    # Slices, so that the columns begin at an offset, in batches of different sizes.
    return pa.concat_tables([table.slice(3, 200), table.slice(210, 0), table.slice(250, 401)])


QUERIES = [
    "SELECT id2, id FROM t WHERE flag ORDER BY id", "SELECT items, text FROM t WHERE id % 4 = 1 ORDER BY id", "SELECT code, count(*) AS n FROM t GROUP BY code ORDER BY code",
    "SELECT max(view) AS a, min(text) AS b FROM t", "SELECT pair, pair AS again FROM t ORDER BY id DESC LIMIT 9", "SELECT count(*) AS n FROM t", "SELECT 1 AS one FROM t LIMIT 3",
    "SELECT a.id, b.text FROM t a JOIN t b ON a.id = b.id2 WHERE a.flag ORDER BY a.id, b.id", "SELECT id FROM t UNION ALL SELECT id2 FROM t ORDER BY 1",
    "SELECT t.id FROM t WHERE t.id IN (SELECT id2 FROM t WHERE code = 'a') ORDER BY 1", "WITH w AS (SELECT * FROM t) SELECT x.view, y.flag FROM w x, w y WHERE x.id = y.id + 1 ORDER BY x.id",
    "SELECT * FROM t ORDER BY id", "SELECT id, sum(id2) OVER (ORDER BY id) AS s FROM t ORDER BY id", "SELECT DISTINCT flag, code FROM t ORDER BY 1, 2 NULLS LAST",
]


@pytest.mark.parametrize("query", QUERIES)
def test_queries_give_the_same_rows_as_over_a_registered_table(query):
    table = _wide()
    with make_runtime(cpu_threads=3) as runtime, qe.Session(runtime) as registered, qe.Session(runtime) as session:
        registered.register("t", table)
        want = pa.table(registered.sql(query).collect())
        for source in (table, table.to_reader()):
            assert pa.table(session.sql(query, tables={"t": source}).collect()).equals(want)


def test_one_table_twice_with_one_column_and_with_all():
    table = _wide()
    want = {row["id"]: row for row in table.to_pylist()}
    with make_runtime(cpu_threads=3) as runtime, qe.Session(runtime) as session:
        # Under one name the statement reads one stream for both, and under two names it reads two.
        for tables in ({"a": table, "b": table}, {"t": table}):
            a, b = ("a", "b") if "a" in tables else ("t a", "t b")
            for left, right in ((a, b), (b, a)):
                query = f"SELECT a.id2 AS half, b.* FROM {left} JOIN {right} ON a.id = b.id ORDER BY b.id"
                rows = pa.table(session.sql(query, tables=tables).collect()).to_pylist()
                assert [row.pop("half") for row in rows] == [row["id2"] for row in want.values()]
                assert rows == list(want.values())
    assert runtime.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("column", [pa.chunked_array([[1, 2], [], [3]]), pa.chunked_array([["a"], [None, "long enough for its own bytes"]]),
                                    pa.chunked_array([pa.StructArray.from_arrays([pa.array([1, 2, 3])], ["a"])])], ids=["numbers", "texts", "structs"])
def test_a_chunked_array_runs_any_number_of_times(column):
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(column)
        want = pa.table(query.collect())
        assert want.num_rows == 3 and pa.table(query.collect()).equals(want)
        both = session.sql("SELECT count(*) AS n FROM a, a AS b", tables={"a": column})
        assert [pa.table(both.collect())["n"].to_pylist() for _ in range(2)] == [[9], [9]]


def test_a_table_runs_any_number_of_times():
    table = _wide()
    frame = polars.from_arrow(table.select(["id", "text"]))
    with make_runtime(cpu_threads=3) as runtime, qe.Session(runtime) as session:
        for source in (table, frame):
            query = session.from_arrow(source).select("id", "text")
            want = pa.table(query.collect())
            assert want.num_rows == table.num_rows
            for _ in range(2):
                assert pa.table(query.collect()).equals(want)
            assert pa.table(query.filter(qe.col("id") > 9).select("id").collect()).num_rows < want.num_rows
            # Several at once, one of them with its rows not read to the end.
            with query.stream(memory_limit="8 MiB") as unread, query.stream(memory_limit="8 MiB") as stream:
                next(iter(unread))
                assert pa.Table.from_batches([batch.to_arrow() for batch in stream]).equals(want)
        statement = session.sql("SELECT sum(id) AS s FROM t", tables={"t": table})
        assert pa.table(statement.collect()).equals(pa.table(statement.collect()))
        # The query keeps the rows that the frame had, also if it changes.
        query = session.from_polars(frame).select("id")
        want = pa.table(query.collect())
        frame[0, "id"] = -1
        assert pa.table(query.collect()).equals(want)
        nothing = session.from_arrow(pa.table({"a": pa.array([], pa.int64())}))
        assert [pa.table(nothing.collect()).num_rows for _ in range(2)] == [0, 0]
    assert runtime.stats()["working_live_bytes"] == 0


def test_a_reader_runs_once_and_the_table_is_let_go():
    table = _wide()
    alive = weakref.ref(table)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        once = session.from_arrow(table.to_reader()).select("id")
        assert pa.table(once.collect()).num_rows == table.num_rows
        for _ in range(2):
            with pytest.raises(ValueError, match="stream input has already been executed"):
                once.collect()
        result = session.from_arrow(table).select("id").limit(5).collect()
        never = session.from_arrow(table).select("text")
        del table, once
        assert pa.table(result)["id"].to_pylist() == [3, 4, 5, 6, 7]
        del result, never
        gc.collect()
        assert alive() is None
    assert runtime.stats()["working_live_bytes"] == runtime.stats()["held_bytes"] == 0


@pytest.mark.parametrize("columns", [["a"], ["a", "b"]])
def test_the_error_of_a_producer_arrives_as_it_is(columns):
    import _quixote_test as support

    class Broken(Exception):
        pass

    error, batches = Broken("no more"), [pa.record_batch({"a": [1], "b": ["x"]})]

    def pull():
        if batches:
            return batches.pop()
        raise error

    class Producer:
        def __arrow_c_stream__(self, requested_schema=None):
            return support.stream(pa.schema([("a", pa.int64()), ("b", pa.string())]), pull, lambda: None)

    with make_runtime() as runtime, qe.Session(runtime) as session:
        with pytest.raises(Broken) as failure:
            session.from_arrow(Producer()).select(*columns).collect()
        assert failure.value is error and not batches
    assert runtime.stats()["working_live_bytes"] == 0
