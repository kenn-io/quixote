"""INTERSECT and EXCEPT between a small and a large table, where one side only has to look for the rows of the other."""
import collections
import random
from decimal import Decimal

import duckdb
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

LARGE, SMALL = 30_000, 700
KINDS = {
    "integer": (pa.int64(), lambda i: i),
    "small integer": (pa.int32(), lambda i: i % 9000),
    "text": (pa.string(), lambda i: f"text {i % 9000}"),
    "decimal": (pa.decimal128(12, 2), lambda i: Decimal(i % 9000) / 4),
    "number": (pa.float64(), lambda i: i % 9000 / 8),
    "flag": (pa.bool_(), lambda i: i % 3 == 0),
}


def table(names, rows, nulls, seed):
    """Rows of these kinds of columns. Some values are null, and in some rows all of them."""
    draw = random.Random(seed)
    values = [draw.randrange(20_000) for _ in range(rows)]
    empty = [nulls and draw.random() < 0.02 for _ in range(rows)]
    columns, fields = [], []
    for n, name in enumerate(names):
        kind, value = KINDS[name]
        columns.append(pa.array([None if e or nulls and draw.random() < 0.1 else value(v) for v, e in zip(values, empty)],
                                kind))
        fields.append(pa.field(f"c{n}", kind, nullable=bool(nulls)))
    return pa.table(columns, schema=pa.schema(fields))


@pytest.mark.parametrize("nulls", ["", "large", "small", "both"])
@pytest.mark.parametrize("names", [("integer",), ("text",), ("integer", "small integer"), ("integer", "text", "flag"),
                                   ("decimal",), ("number", "integer")], ids=" and ".join)
def test_same_rows_as_duckdb(names, nulls):
    large = table(names, LARGE, nulls in ("large", "both"), 1)
    small = table(names, SMALL, nulls in ("small", "both"), 2)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session, duckdb.connect() as duck:
        for connection in (session, duck):
            connection.register("large", large)
            connection.register("small", small)
        for operation in ("INTERSECT", "EXCEPT", "INTERSECT ALL", "EXCEPT ALL"):
            for sides in (("large", "small"), ("small", "large")):
                query = f"SELECT * FROM {sides[0]} {operation} SELECT * FROM {sides[1]}"
                order = " ORDER BY " + ", ".join(f"{i + 1} NULLS LAST" for i in range(len(names)))
                expected = duck.execute(query + order).to_arrow_table().to_pylist()
                assert pa.table(session.sql(query + order).collect()).to_pylist() == expected, query
                with session.sql(query).stream() as stream:
                    assert sum(batch.num_rows for batch in stream) == len(expected), query


def test_null_equals_null():
    with qe.Session() as session:
        session.register("large", pa.table({"a": [None, 1, 2, None] * 5000, "b": [None, None, 5, 6] * 5000}))
        session.register("small", pa.table({"a": [None, 1, None, 7], "b": [None, None, 6, None]}))
        rows = lambda query: sorted(pa.table(session.sql(query).collect()).to_pylist(), key=str)
        assert rows("SELECT * FROM small INTERSECT SELECT * FROM large") == [
            {"a": 1, "b": None}, {"a": None, "b": 6}, {"a": None, "b": None}]
        assert rows("SELECT * FROM small EXCEPT SELECT * FROM large") == [{"a": 7, "b": None}]
        assert rows("SELECT * FROM large EXCEPT SELECT * FROM small") == [{"a": 2, "b": 5}]


def test_names_and_types_come_from_the_left_side():
    with qe.Session() as session:
        session.register("large", pa.table({"x": pa.array(range(20_000), pa.int64())}))
        session.register("small", pa.table({"y": pa.array([5, 5, -1], pa.int32())}))
        for query, name, rows in (("SELECT x FROM large INTERSECT SELECT y FROM small", "x", [5]),
                                  ("SELECT y FROM small INTERSECT SELECT x FROM large", "y", [5]),
                                  ("SELECT y FROM small EXCEPT SELECT x FROM large", "y", [-1])):
            result = pa.table(session.sql(query).collect())
            assert result.to_pydict() == {name: rows} and result.schema.types == [pa.int64()]


def test_a_stream_can_be_the_large_side():
    schema = pa.schema([("x", pa.int64())])
    with qe.Session() as session:
        session.register("small", pa.table({"x": [3, 3, None, 50_000]}))
        for operation, rows in (("INTERSECT", [3, None]), ("EXCEPT", [50_000])):
            batches = (pa.record_batch([[None, *range(i, i + 1000)]], schema=schema) for i in range(0, 20_000, 1000))
            stream = session.from_arrow(pa.RecordBatchReader.from_batches(schema, batches))
            query = f"SELECT x FROM small {operation} SELECT x FROM s ORDER BY x NULLS LAST"
            assert pa.table(session.sql(query, tables={"s": stream}).collect())["x"].to_pylist() == rows


def test_only_one_side_is_made_distinct():
    # Grouping the rows of both sides takes many times longer if one of them is large.
    numbers = lambda n, kind, nullable: pa.table({"x": pa.array(range(n), kind)}, schema=pa.schema([pa.field("x", kind, nullable)]))
    texts = lambda n: pa.table({"x": [f"text {i}" for i in range(n)]}, schema=pa.schema([pa.field("x", pa.string(), False)]))
    with qe.Session() as session:
        for name, rows in {"large": numbers(20_000, pa.int64(), False), "small": numbers(100, pa.int64(), False),
                           "texts": texts(20_000), "few_texts": texts(100), "many_texts": texts(19_000)}.items():
            session.register(name, rows)
        plan = lambda query: session.sql(query).explain()
        assert plan("SELECT x FROM large INTERSECT SELECT x FROM small").count("semi join") == 1
        assert plan("SELECT x FROM small EXCEPT SELECT x FROM large").count("anti join") == 1
        assert plan("SELECT x FROM large EXCEPT SELECT x FROM small").count("anti join") == 1
        assert plan("SELECT x FROM texts INTERSECT SELECT x FROM few_texts").count("semi join") == 1
        # Texts have no short way through a join, so it does not pay for sides of about the same size.
        assert "join" not in plan("SELECT x FROM texts INTERSECT SELECT x FROM many_texts")
        assert "join" not in plan("SELECT x FROM large INTERSECT ALL SELECT x FROM small")


# How often each statement removes duplicates. Only a UNION that reads another one can do its work too, and only
# if the rows need no conversion in between: `d` has another type than the others.
CHAINS = {
    "{a} UNION {b} UNION {c}": 1,
    "{a} UNION ALL {b} UNION {c}": 1,
    "{a} UNION ({b} UNION {c})": 1,
    "(({a} UNION {b}) UNION ALL {c}) UNION {a}": 1,
    "SELECT * FROM ({a} UNION {b} UNION {c}) v WHERE x > 1": 1,
    "({a} UNION {b}) UNION ALL {c}": 1,
    "({a} UNION {b} ORDER BY x LIMIT 2) UNION {c}": 2,
    "{a} UNION {b} UNION BY NAME SELECT 7 AS y, x FROM c": 1,
    "{a} UNION {b} UNION {d}": 2,
    "{d} UNION {a} UNION {b}": 1,
    "{d} UNION ({a} UNION {b})": 2,
    "{a} UNION {b} UNION {d} UNION {c} UNION {d}": 2,
}


@pytest.mark.parametrize("statement", CHAINS)
def test_a_chain_of_unions_removes_duplicates_once(statement):
    tables = {"a": pa.table({"x": [1, 2, 2, None]}), "b": pa.table({"x": [2, 3, 3, None]}), "c": pa.table({"x": [3, 5, 4, 4]}),
              "d": pa.table({"x": [3.0, 1.5, 4.0, 4.0]})}
    session, duck = qe.Session(), duckdb.connect()
    for name, table in tables.items():
        session.register(name, table)
        duck.register(name, table)
    sql = statement.format(**{name: f"SELECT x FROM {name}" for name in tables})
    assert session.sql(sql).explain().count("-> distinct") == CHAINS[statement]
    rows = zip(*session.sql(sql).to_arrow().to_pydict().values())
    assert collections.Counter(rows) == collections.Counter(duck.execute(sql).fetchall())


def test_a_cast_between_two_unions_stays():
    # 0.1 and 0.10000000149 are equal as FLOAT, the type of the first two parts.
    sql = "SELECT 0.1::FLOAT AS x UNION SELECT 0.10000000149::FLOAT UNION SELECT 0.5::DOUBLE"
    rows = qe.Session().sql(sql).to_arrow()["x"].to_pylist()
    assert sorted(rows) == [0.10000000149011612, 0.5]


@pytest.mark.parametrize("nullable", [(False, False), (True, False), (False, True), (True, True)])
@pytest.mark.parametrize("operation", ["INTERSECT", "EXCEPT"])
def test_schema_of_the_result(operation, nullable):
    # The rows of an INTERSECT can come from the right side, but its columns are those of the left one.
    def rows(side, n, can_be_null):
        return pa.table({f"{side}x": pa.array(range(n), pa.int64())}, schema=pa.schema(
            [pa.field(f"{side}x", pa.int64(), can_be_null, metadata={"side": side})], metadata={"table": side}))
    schemas = []
    for sizes in ((20_000, 100), (100, 20_000), (100, 90)):  # the last one is too small for a join
        with qe.Session() as session:
            session.register("l", rows("left", sizes[0], nullable[0]))
            session.register("r", rows("right", sizes[1], nullable[1]))
            query = session.sql(f"SELECT leftx FROM l {operation} SELECT rightx FROM r")
            assert ("join" in query.explain()) == (max(sizes) > 10_000)
            schemas.append(pa.table(query.collect()).schema)
    assert schemas[0].equals(schemas[2], check_metadata=True) and schemas[1].equals(schemas[2], check_metadata=True)
    assert schemas[0].field("leftx").nullable == any(nullable)


def scanned(session, query):
    """How many rows each scan of a table gave."""
    operators = session.sql(query).collect(profile=True).profile.operators
    return sorted(operator["rows_out"] for operator in operators if operator["name"] == "TableScan")


def test_the_large_side_is_read_again_only_for_null():
    rows = 2_000_000
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        session.register("large", pa.table({"x": pa.array(range(rows), pa.int64())}))
        session.register("small", pa.table({"x": pa.array(range(100), pa.int64())}))
        session.register("with_null", pa.table({"x": pa.array([None, *range(100)], pa.int64())}))
        for query in ("SELECT x FROM small INTERSECT SELECT x FROM large", "SELECT x FROM small EXCEPT SELECT x FROM large"):
            assert sum(scanned(session, query)) < 1.5 * rows
            assert sum(scanned(session, query.replace("small", "with_null"))) >= 2 * rows


@pytest.mark.parametrize("operation", ["INTERSECT", "EXCEPT"])
def test_a_large_distinct_side_can_go_to_disk(tmp_path, operation):
    # Both columns can be null. The distinct rows of the left side take several times the limit.
    rows = 1_500_000
    with make_runtime(cpu_threads=4, io_threads=2, spill_directory=tmp_path.resolve()) as runtime, \
            qe.Session(runtime, query_memory_limit="8 MiB") as session:
        session.register("a", pa.table({"x": pa.array(range(rows), pa.int64())}))
        session.register("b", pa.table({"x": pa.array(range(0, 3 * rows, 2), pa.int64())}))
        query = f"SELECT count(*) AS n FROM (SELECT x FROM a {operation} SELECT x FROM b) AS t"
        assert "join" in session.sql(query).explain()
        assert pa.table(session.sql(query).collect())["n"].to_pylist() == [rows // 2]
        assert runtime.stats()["total_spilled_bytes"]
