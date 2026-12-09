from decimal import Decimal

import duckdb
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.mark.parametrize(("type_", "pair"), [
    (pa.int32(), [1, -1]), (pa.int64(), [2**56, 0]),
    (pa.float32(), [0.0, float("nan")]), (pa.float64(), [0.0, float("nan")]), (pa.bool_(), [False, True]),
    (pa.date32(), [0, -1]), (pa.decimal128(38, 2), [Decimal("18446744073709551616.00"), Decimal(0)]),
    (pa.string(), ["", "é"]), (pa.binary(), [b"", b"\x00\xff"]),
    (pa.timestamp("us"), [1, -1]), (pa.timestamp("us", tz="UTC"), [1, -1]),
])
def test_distinct_values_and_counts(type_, pair):
    first, second = pair
    other = -0.0 if pa.types.is_floating(type_) else first
    values = pa.array([first, None, second, other, second, None, None], type_)
    table = pa.table({"k": [1, 1, 1, 1, 1, None, None], "v": values})
    with make_runtime() as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        db.register("t", table)
        q = session.from_arrow(table.to_batches()[0])
        distinct = q.distinct()
        assert "distinct" in distinct.explain().lower()
        with distinct.stream() as stream:
            rows = pa.RecordBatchReader.from_stream(stream).read_all()
        assert rows.schema == table.schema
        db.register("actual", rows)
        assert db.sql("select count(*) from actual").fetchall() == [(4,)]
        assert not db.sql("(select distinct * from t) except all from actual").fetchall()
        grouped = q.group_by([qe.col("k")], [qe.col("v").count_distinct().alias("n"),
                                             qe.count_rows().alias("rows")])
        result = pa.table(grouped.collect()).sort_by("k")
        assert result.to_pydict() == {"k": [1, None], "n": [2, 0], "rows": [5, 2]}
        assert result.schema.field("n") == pa.field("n", pa.int64(), nullable=False)
        for source, count in [(q, 2), (q.filter(qe.lit(False)), 0)]:
            assert pa.table(source.group_by([], [qe.col("v").count_distinct()]).collect()).to_pydict() == {
                "count_distinct(v)": [count]}
        assert q.filter(qe.lit(False)).distinct().collect().num_rows == 0


def test_mixed_counts_with_post_aggregation():
    table = pa.table({"k": [None, None, None, None, "a"], "x": [1, 2, 1, None, None],
                      "y": [3, 3, 5, 5, None]})
    x, y = qe.col("x"), qe.col("y")
    with make_runtime() as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        db.register("t", table)
        q = session.from_arrow(table.to_batches()[0])
        for keys in [[], ["k"]]:
            aggs = [(x.count_distinct() + 1).alias("next"), y.count_distinct().alias("ys"),
                    x.count_distinct().alias("xs"), (x + 1).count_distinct().alias("offsets"),
                    x.sum(), x.count(), qe.count_rows(), y.min(), y.max(), y.avg()]
            result = pa.table(q.group_by(*keys).agg(*aggs).collect())
            db.register("actual", result)
            key = "k," if keys else ""
            group = "group by k" if keys else ""
            expected = (f"select {key} count(distinct x)+1, count(distinct y), count(distinct x), "
                        f"count(distinct x+1), sum(x), count(x), count(*), min(y), max(y), avg(y) from t {group}")
            assert db.sql(f"({expected}) except all from actual").fetchall() == []
            assert db.sql(f"from actual except all ({expected})").fetchall() == []
        with pytest.raises(ValueError):
            q.select(x.count_distinct())
        with pytest.raises(ValueError):
            q.group_by("k").agg(x.sum().count_distinct())
        with pytest.raises(ValueError):
            q.group_by("k").agg(qe.col("missing").count_distinct())


@pytest.mark.parametrize("count", [False, True])
def test_distinct_spill_and_close(tmp_path, count):
    n = 100_003
    table = pa.table({"x": [str(i) for i in range(n)] * 2})
    with make_runtime(cpu_threads=1, spill_directory=tmp_path.resolve()) as runtime, qe.Session(runtime) as session:
        def query():
            q = session.from_arrow(table.to_batches()[0])
            return q.group_by().agg(qe.col("x").count_distinct()) if count else q.distinct()
        with query().stream(memory_limit="8 MiB") as stream:
            batches = pa.RecordBatchReader.from_stream(stream).read_all()
        if count:
            assert batches.column(0).to_pylist() == [n]
        else:
            assert sorted(map(int, batches.column(0).to_pylist())) == list(range(n))
        assert runtime.stats()["total_spilled_bytes"] > 0
        with query().stream(memory_limit="8 MiB") as stream:
            if not count:
                next(iter(stream))
        assert runtime.stats()["spilled_bytes"] == 0
        assert not list(tmp_path.iterdir())


def test_distinct_preserves_schema_and_composes(tmp_path):
    schema = pa.schema([pa.field("id", pa.int64(), nullable=False, metadata={b"key": b"order"}),
                        pa.field("v", pa.string())], metadata={b"source": b"sales"})
    batch = pa.record_batch([[1, 1, 2, 2, 3], ["a", "a", None, None, "a"]], schema)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(batch)
        unique = q.union_all(q).distinct()
        assert pa.table(unique.collect()).schema.equals(schema, check_metadata=True)
        other = session.from_arrow(pa.record_batch({"id": [2, 3]}))
        path = tmp_path / "unique.parquet"
        (unique.join(other, on="id", how="semi").filter(qe.col("id") >= 2)
         .window(qe.row_number().alias("row"), order_by=["id"])
         .select("id", "row").distinct().sort("id").limit(2).write_parquet(path))
        assert pa.table(session.scan_parquet(path).collect()).to_pydict() == {"id": [2, 3], "row": [1, 2]}


def test_count_distinct_cancel_with_live_spill(tmp_path):
    from threading import Event

    entered, release = Event(), Event()
    with make_runtime(cpu_threads=1, spill_directory=tmp_path.resolve()) as runtime, qe.Session(runtime) as session:
        schema = pa.schema([("x", pa.string())])

        def batches():
            for start in range(0, 200_000, 4096):
                yield pa.record_batch([[str(start + i) for i in range(4096)]], schema)
                if runtime.stats()["spilled_bytes"]:
                    entered.set()
                    assert release.wait(30)
                    return

        source = pa.RecordBatchReader.from_batches(schema, batches())
        q = session.from_arrow(source).group_by().agg(qe.col("x").count_distinct())
        with q.stream(memory_limit="4 MiB") as stream:
            try:
                assert entered.wait(30)
                session.cancel()
            finally:
                release.set()
            with pytest.raises(qe.CancelledError):
                next(stream)
        assert runtime.stats()["spilled_bytes"] == 0
        assert list(tmp_path.iterdir()) == []


def test_mixed_counts_across_sorted_spill_runs(tmp_path):
    n = 120_003
    source = pa.record_batch({"k": [i % 3 for i in range(n)], "a": [i % 1009 for i in range(n)],
                              "b": [(i // 3) % 11 if i % 3 else None for i in range(n)]})
    with make_runtime(cpu_threads=2, spill_directory=tmp_path.resolve()) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(source).group_by("k").agg(qe.col("a").count_distinct().alias("a"),
                                                        qe.col("b").count_distinct().alias("b"),
                                                        qe.count_rows().alias("n"))
        result = pa.table(q.collect(memory_limit="8 MiB")).sort_by("k")
        assert result.to_pydict() == {"k": [0, 1, 2], "a": [1009] * 3, "b": [0, 11, 11], "n": [40001] * 3}
        assert runtime.stats()["spilled_bytes"] == 0 < runtime.stats()["total_spilled_bytes"]
        assert list(tmp_path.iterdir()) == []


def test_wide_decimal_keys_merge_and_spill(tmp_path):
    # All values have the same low 64 bits. Independent input batches assign
    # different dictionary IDs when their rows arrive in reverse order.
    values = [Decimal(i << 64) for i in range(12_000)] + [None]
    t = pa.decimal128(38, 0)
    schema = pa.schema([("d", t), pa.field("x", pa.int64(), nullable=False)])
    batch = pa.record_batch([values, [1] * len(values)], schema)
    reverse = pa.record_batch([values[::-1], [2] * len(values)], schema)
    table = pa.Table.from_batches([batch, reverse] * 4)
    with make_runtime(cpu_threads=4, spill_directory=tmp_path.resolve()) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(table).distinct()
        assert q.collect(memory_limit="12 MiB", max_contexts=4).num_rows == len(values) * 2
        q = session.from_arrow(table).group_by("d").agg(qe.col("x").count_distinct().alias("n"))
        result = pa.table(q.collect(memory_limit="12 MiB", max_contexts=4))
        assert result.num_rows == len(values)
        assert set(result["d"].to_pylist()) == set(values)
        assert set(result["n"].to_pylist()) == {2}
        assert runtime.stats()["spilled_bytes"] == 0 < runtime.stats()["total_spilled_bytes"]
        assert not list(tmp_path.iterdir())


# One COUNT(DISTINCT) beside sums, counts and extremes is answered by grouping twice:
# first by the keys and the distinct value, then by the keys. The plan used to sort the
# whole input. Checked against DuckDB with and without keys, nulls and an empty input.
@pytest.mark.parametrize("threads", [1, 4])
def test_one_distinct_count_beside_other_aggregates_groups_twice(threads):
    n = 20000
    table = pa.table({
        "k": pa.array([None if i % 13 == 5 else i % 7 for i in range(n)], pa.int32()),
        "v": pa.array([None if i % 17 == 3 else (i * 31) % 97 for i in range(n)], pa.int64()),
        "x": pa.array([None if i % 5 == 1 else i % 1000 - 500 for i in range(n)], pa.int64()),
        "d": pa.array([None if i % 9 == 2 else Decimal(i % 3000) / 100 for i in range(n)], pa.decimal128(12, 2)),
        "s": pa.array([None if i % 4 == 0 else f"s{i % 53:02d}" for i in range(n)], pa.string()),
    })
    aggregates = ("count(DISTINCT v) AS dv, count(*) AS n, count(x) AS c, sum(x) AS t, sum(d) AS td, "
                  "min(x) AS lo, max(s) AS hi, count(DISTINCT v) + count(*) AS both, min(v) AS mv")
    with make_runtime(cpu_threads=threads) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        db.register("t", table)
        session.register("t", table)
        for where in ("", " WHERE x > 100", " WHERE k IS NULL", " WHERE x > 5000"):
            for keys in ("", "k"):
                select = f"{keys + ', ' if keys else ''}{aggregates} FROM t{where}"
                group = f" GROUP BY {keys} ORDER BY {keys} NULLS LAST" if keys else ""
                sql = f"SELECT {select}{group}"
                query = session.sql(sql)
                plan = query.explain()
                assert "mark distinct" not in plan and "sort" not in plan.split("reduce")[0].split("group")[0], plan
                assert pa.table(query.collect()).to_pylist() == db.sql(sql).to_arrow_table().to_pylist(), sql
        # The sum of each distinct value could overflow where the total does not, so a sum of
        # decimals with over 18 digits is still made in one step.
        big = Decimal("5" + "0" * 37)
        wide = pa.table({"k": [1, 1, 1, 1], "v": [7, 7, 8, 8],
                         "w": pa.array([big, big, -big, -big], pa.decimal128(38, 0))})
        session.register("wide", wide)
        for sql, want in (("SELECT count(DISTINCT v) AS dv, sum(w) AS t FROM wide", [{"dv": 2, "t": Decimal(0)}]),
                          ("SELECT k, count(DISTINCT v) AS dv, sum(w) AS t FROM wide GROUP BY k",
                           [{"k": 1, "dv": 2, "t": Decimal(0)}])):
            assert pa.table(session.sql(sql).collect()).to_pylist() == want, sql
        # A second distinct column still takes the sorting plan, and is right.
        sql = "SELECT count(DISTINCT v) AS dv, count(DISTINCT x) AS dx, count(*) AS n FROM t"
        query = session.sql(sql)
        assert "mark distinct" in query.explain()
        assert pa.table(query.collect()).to_pylist() == db.sql(sql).to_arrow_table().to_pylist(), sql


@pytest.mark.parametrize("threads", [1, 4])
def test_an_average_beside_one_distinct_count_groups_twice(threads):
    import math
    n = 20000
    top = 2**63 - 1
    table = pa.table({
        "k": pa.array([None if i % 13 == 5 else i % 7 for i in range(n)], pa.int32()),
        "v": pa.array([None if i % 17 == 3 else (i * 31) % 97 for i in range(n)], pa.int64()),
        "x": pa.array([None if i % 5 == 1 else i % 1000 - 500 for i in range(n)], pa.int64()),
        "small": pa.array([None if i % 6 == 1 else i % 100 - 50 for i in range(n)], pa.int8()),
        "u": pa.array([None if i % 8 == 1 else 2**64 - 1 - i % 50 for i in range(n)], pa.uint64()),
        # Sums of these pass 64 bits within one distinct value, and the average does not.
        "big": pa.array([None if i % 11 == 1 else top - i % 3 for i in range(n)], pa.int64()),
        "d": pa.array([None if i % 9 == 2 else Decimal(i % 3000 - 1500) / 100 for i in range(n)], pa.decimal128(12, 2)),
        "f": pa.array([None if i % 7 == 2 else (i % 64) / 4 for i in range(n)], pa.float64()),
        "g": pa.array([None if i % 7 == 3 else (i % 32) / 2 for i in range(n)], pa.float32()),
        "empty": pa.array([None] * n, pa.int64()),
    })
    names = ["x", "small", "u", "big", "d", "f", "g", "empty"]
    averages = ", ".join(f"avg({name}) AS a_{name}" for name in names)
    with make_runtime(cpu_threads=threads) as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        for where in ("", " WHERE x > 100", " WHERE k IS NULL", " WHERE x > 5000"):
            for keys in ("", "k"):
                group = f" GROUP BY {keys} ORDER BY {keys} NULLS LAST" if keys else ""
                prefix = f"{keys}, " if keys else ""
                query = session.sql(f"SELECT {prefix}count(DISTINCT v) AS dv, count(*) AS n, {averages} FROM t{where}{group}")
                plan = query.explain()
                assert "mark distinct" not in plan and "sort" not in plan.split("reduce")[0].split("group")[0], plan
                got = pa.table(query.collect())
                # The engine's own average of the same rows, with no distinct count beside it.
                want = pa.table(session.sql(f"SELECT {prefix}count(*) AS n, {averages} FROM t{where}{group}").collect())
                assert got["n"].to_pylist() == want["n"].to_pylist()
                for name in names:
                    column = f"a_{name}"
                    assert got[column].type == want[column].type == pa.float64()
                    if name in ("f", "g"):
                        # Floats add up in another order, as they do on several threads.
                        for a, b in zip(got[column].to_pylist(), want[column].to_pylist()):
                            assert (a is None and b is None) or math.isclose(a, b, rel_tol=1e-12), (column, where, keys)
                    else:
                        assert got[column].to_pylist() == want[column].to_pylist(), (column, where, keys)
        # A decimal of more than 18 digits keeps the single sum of the sorting plan.
        wide = pa.table({"v": [7, 7, 8, 8], "w": pa.array([Decimal(10) ** 30] * 4, pa.decimal128(38, 0))})
        session.register("wide", wide)
        query = session.sql("SELECT count(DISTINCT v) AS dv, avg(w) AS a FROM wide")
        assert "mark distinct" in query.explain()
        assert pa.table(query.collect()).to_pylist() == [{"dv": 2, "a": 1e30}]


def test_a_distinct_count_that_outgrows_its_memory_runs_again_sorted():
    # Every row is its own (k, x) group, so grouping twice holds a group for each row. Sorting holds
    # each row once, which is less. The groups of 200,000 rows take about 100 bytes each before any
    # table has room to spare, which is 19 MiB, and the sorted rows take two index entries of 16
    # bytes each. A limit of 12 MiB lies between the two on every platform.
    n = 200_000
    table = pa.table({"k": pa.array([i % 50 for i in range(n)], pa.int64()), "x": pa.array(list(range(n)), pa.int64()),
                      "d": pa.array([Decimal(i % 3000) / 100 for i in range(n)], pa.decimal128(12, 2)),
                      "few": pa.array([i % 10 for i in range(n)], pa.int64())})
    other = pa.table({"k": pa.array(list(range(50)), pa.int64()), "name": [f"n{i}" for i in range(50)]})
    sql = "SELECT k, count(DISTINCT x) AS dx, sum(d) AS td, count(*) AS n FROM t GROUP BY k"
    joined = "SELECT o.name, count(DISTINCT t.x) AS dx, sum(t.d) AS td FROM t JOIN o ON t.k = o.k GROUP BY o.name"
    ordered = lambda rows: sorted(rows, key=lambda row: str(next(iter(row.values()))))

    def run(query, **options):
        # The rows in key order, and the operators of the run that produced them.
        result = query.collect(profile=True, **options)
        return ordered(pa.table(result).to_pylist()), [op["name"] for op in result.profile.to_dict()["operators"]]

    with make_runtime(cpu_threads=2) as runtime:
        with qe.Session(runtime, query_memory_limit="512 MiB") as roomy:
            roomy.register("t", table)
            roomy.register("o", other)
            want, operators = run(roomy.sql(sql))
            assert "Sort" not in operators and operators.count("GroupBy") == 2
            assert [row["dx"] for row in want] == [n // 50] * 50
            want_joined, operators = run(roomy.sql(joined))
            assert "Sort" not in operators
            # One execution with less memory than the groups need gives the same rows, sorted.
            rows, operators = run(roomy.sql(sql), memory_limit="12 MiB")
            assert rows == want and "Sort" in operators
            # So does a join of tables, which can be read again. Its sorted rows take 12 MiB and its
            # groups 18 MiB at the least.
            rows, operators = run(roomy.sql(joined), memory_limit="15 MiB")
            assert rows == want_joined and "Sort" in operators
        with qe.Session(runtime, query_memory_limit="12 MiB") as tight:
            tight.register("t", table)
            rows, operators = run(tight.sql(sql))
            assert rows == want and "Sort" in operators
            # A stream of results runs again too, before it has delivered anything.
            with tight.sql(sql).stream() as stream:
                assert ordered(pa.Table.from_batches([pa.record_batch(b) for b in stream]).to_pylist()) == want
            # An Arrow stream is spent by its first reader, so it has no second run.
            spent = tight.from_arrow(table).group_by("k").agg(
                qe.col("x").count_distinct().alias("dx"), qe.col("d").sum().alias("td"), qe.count_rows().alias("n"))
            with pytest.raises(qe.ResourceLimitError):
                spent.collect()
        # Ten distinct values need ten groups a key, where the sorted rows would not fit. Grouping
        # twice is still what runs.
        with qe.Session(runtime, query_memory_limit="6 MiB") as small:
            small.register("t", table)
            rows, operators = run(small.sql("SELECT k, count(DISTINCT few) AS dx, count(*) AS n FROM t GROUP BY k"))
            assert "Sort" not in operators and [row["dx"] for row in rows] == [1] * 50
        # Where neither plan fits, the query fails as it did: the sort's index alone is 3 MiB.
        with qe.Session(runtime, query_memory_limit="2 MiB") as tiny:
            tiny.register("t", table)
            with pytest.raises(qe.ResourceLimitError):
                tiny.sql(sql).collect()
