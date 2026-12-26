from decimal import Decimal
import os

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
        assert pa.table(q.select(x.count_distinct()).collect())[0].to_pylist() == [2]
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


def test_distinct_text_runs_with_nulls_and_empty_strings():
    # Equal strings can belong to different pairs. A null group is distinct
    # from an empty string, and a null operand contributes to neither set.
    batch = pa.record_batch({
        "k": ["skip", "", "", None, None, "", "Ab", "ab", "Ab", "ab", "none"],
        "x": [99, 0, 0, 0, 2, 3, -1, -1, -1, 5, None],
    }).slice(1)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", pa.Table.from_batches([batch, batch.slice(2)]))
        totals = session.sql("SELECT count(*) AS n, count(DISTINCT k) AS texts, count(DISTINCT lower(k)) AS folded, "
                             "sum(DISTINCT x) AS s, avg(DISTINCT x) AS a FROM t")
        assert pa.table(totals.collect()).to_pydict() == {
            "n": [18], "texts": [4], "folded": [3], "s": [9], "a": [1.8],
        }
        pairs = session.sql("SELECT k, count(*) AS n, count(DISTINCT x) AS c, sum(DISTINCT x) AS s, avg(DISTINCT x) AS a "
                            "FROM t GROUP BY k ORDER BY k NULLS LAST")
        assert pa.table(pairs.collect()).to_pydict() == {
            "k": ["", "Ab", "ab", "none", None], "n": [4, 4, 4, 2, 4], "c": [2, 1, 2, 0, 2],
            "s": [3, -1, 4, None, 2], "a": [1.5, -1.0, 2.0, None, 1.0],
        }


def test_distinct_text_and_wide_decimals_share_a_tile():
    # The wide values have identical low words. The first two tuples
    # repeat across a null, and two groups have the same folded text.
    big = Decimal(1 << 64)
    table = pa.table({
        "k": ["AA", "aa", None, "AA", "aa", "aa", "AA", None],
        "d": pa.array([big, 0, big, big, 0, big, None, big], pa.decimal128(30, 0)),
        "x": ["", "", None, "", "", "x", "x", None],
    })
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        by_text = session.sql("SELECT lower(k) AS g, count(DISTINCT d) AS c, sum(DISTINCT d) AS s, "
                              "count(DISTINCT x) AS texts FROM t GROUP BY g ORDER BY g NULLS LAST")
        assert pa.table(by_text.collect()).to_pydict() == {
            "g": ["aa", None], "c": [2, 1], "s": [big, big], "texts": [2, 0],
        }
        by_both = session.sql("SELECT lower(k) AS g, d, count(DISTINCT x) AS c, count(*) AS n "
                              "FROM t GROUP BY g, d ORDER BY g NULLS LAST, d NULLS LAST")
        assert pa.table(by_both.collect()).to_pydict() == {
            "g": ["aa", "aa", "aa", None], "d": [0, big, None, big], "c": [1, 2, 1, 0], "n": [2, 3, 1, 2],
        }


def test_mixed_counts_across_sorted_spill_runs(tmp_path):
    n = 120_003
    source = pa.record_batch({
        "k": [i % 3 for i in range(n)],
        "a": [f"distinct-spill-key-payload-{i % 40001:05d}" for i in range(n)],
        "b": [(i // 3) % 11 if i % 3 else None for i in range(n)],
    })
    with make_runtime(cpu_threads=2, spill_directory=tmp_path.resolve()) as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(source).group_by("k").agg(qe.col("a").count_distinct().alias("a"),
                                                        qe.col("b").count_distinct().alias("b"),
                                                        qe.count_rows().alias("n"))
        result = pa.table(q.collect(memory_limit="6 MiB")).sort_by("k")
        assert result.to_pydict() == {"k": [0, 1, 2], "a": [40001] * 3, "b": [0, 11, 11], "n": [40001] * 3}
        assert runtime.stats()["spilled_bytes"] == 0 < runtime.stats()["total_spilled_bytes"]
        session.register("t", source)
        totals = session.sql("SELECT count(DISTINCT a) AS texts, count(DISTINCT b) AS nums, count(*) AS n FROM t")
        for limit in ["64 MiB", "4 MiB"]:
            before = runtime.stats()["total_spilled_bytes"]
            assert pa.table(totals.collect(memory_limit=limit)).to_pydict() == {
                "texts": [40001], "nums": [11], "n": [n],
            }
            if limit == "4 MiB":
                assert runtime.stats()["total_spilled_bytes"] > before
            assert runtime.stats()["spilled_bytes"] == runtime.stats()["working_live_bytes"] == 0
        assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(("key_type", "key", "limit"), [
    (pa.int32(), -1, None), (pa.int64(), -(1 << 40), None), (pa.int32(), -1, "4 MiB"),
])
def test_distinct_integer_runs_across_batches_and_groups(tmp_path, key_type, key, limit):
    # At each run boundary just the key or just the value changes. Slices
    # revisit pairs after partitioning, with nonzero Arrow offsets.
    n = 18_002
    keys = pa.array([key, key, 0, 0, 0, 0, key, key] * (n // 2), key_type)
    values = pa.array([i for i in range(n) for _ in range(4)], pa.int64())
    batch = pa.record_batch({"k": keys, "x": values})
    tail = pa.record_batch([[None, None, 0, key, None], [0, 0, None, n, None]], schema=batch.schema)
    table = pa.Table.from_batches([batch, batch.slice(1), tail, batch.slice(3)])
    with make_runtime(cpu_threads=2, spill_directory=tmp_path.resolve()) as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        sql = ("SELECT k, count(*) AS rows, count(DISTINCT x) AS c, sum(DISTINCT x) AS s, "
               "avg(DISTINCT x) AS a FROM t GROUP BY k ORDER BY k NULLS LAST")
        options = {"memory_limit": limit} if limit else {}
        result = pa.table(session.sql(sql).collect(**options))
        assert result.to_pydict() == {
            "k": [key, 0, None], "rows": [6 * n - 2, 6 * n, 3], "c": [n + 1, n, 1],
            "s": [n * (n + 1) // 2, n * (n - 1) // 2, 0], "a": [n / 2, (n - 1) / 2, 0.0],
        }
        totals = session.sql("SELECT count(DISTINCT k) AS groups, count(DISTINCT x) AS vals FROM t")
        assert pa.table(totals.collect(**options)).to_pydict() == {"groups": [2], "vals": [n + 1]}
        runs = session.sql("SELECT count(*) AS rows, count(DISTINCT x) AS c, sum(DISTINCT x) AS s, "
                           "avg(DISTINCT x) AS a FROM t")
        assert pa.table(runs.collect(**options)).to_pydict() == {
            "rows": [12 * n + 1], "c": [n + 1], "s": [n * (n + 1) // 2], "a": [n / 2],
        }
        text = session.sql("SELECT CAST(k AS VARCHAR) AS g, count(*) AS rows, count(DISTINCT x) AS c, "
                           "sum(DISTINCT x) AS s, avg(DISTINCT x) AS a FROM t GROUP BY g ORDER BY g NULLS LAST")
        assert pa.table(text.collect(**options)).to_pydict() == {
            "g": [str(key), "0", None], "rows": [6 * n - 2, 6 * n, 3], "c": [n + 1, n, 1],
            "s": [n * (n + 1) // 2, n * (n - 1) // 2, 0], "a": [n / 2, (n - 1) / 2, 0.0],
        }
        if limit:
            assert runtime.stats()["spilled_bytes"] == 0 < runtime.stats()["total_spilled_bytes"]
            assert not list(tmp_path.iterdir())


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


# COUNT(DISTINCT) beside sums, counts and extremes is answered in the pass that computes
# them, without sorting the input. Checked against DuckDB with and without keys, nulls
# and an empty input.
@pytest.mark.parametrize("threads", [1, 4])
def test_distinct_counts_beside_other_aggregates(threads):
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
                assert "sort" not in plan.split("reduce")[0].split("group")[0], plan
                assert pa.table(query.collect()).to_pylist() == db.sql(sql).to_arrow_table().to_pylist(), sql
        # A sum of decimals with over 18 digits beside a distinct count: the partial sums
        # here pass 38 digits in either direction and the total does not.
        big = Decimal("5" + "0" * 37)
        wide = pa.table({"k": [1, 1, 1, 1], "v": [7, 7, 8, 8],
                         "w": pa.array([big, big, -big, -big], pa.decimal128(38, 0))})
        session.register("wide", wide)
        for sql, want in (("SELECT count(DISTINCT v) AS dv, sum(w) AS t FROM wide", [{"dv": 2, "t": Decimal(0)}]),
                          ("SELECT k, count(DISTINCT v) AS dv, sum(w) AS t FROM wide GROUP BY k",
                           [{"k": 1, "dv": 2, "t": Decimal(0)}])):
            assert pa.table(session.sql(sql).collect()).to_pylist() == want, sql
        # Several distinct operands in one query are counted without sorting.
        sql = "SELECT count(DISTINCT v) AS dv, count(DISTINCT x) AS dx, count(*) AS n FROM t"
        query = session.sql(sql)
        plan = query.explain()
        assert "sort" not in plan, plan
        assert pa.table(query.collect()).to_pylist() == db.sql(sql).to_arrow_table().to_pylist(), sql


@pytest.mark.parametrize("threads", [1, 4])
def test_an_average_beside_one_distinct_count(threads):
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
                assert "sort" not in plan.split("reduce")[0].split("group")[0], plan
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
        # An average of decimals with over 18 digits beside a distinct count does not sort.
        wide = pa.table({"v": [7, 7, 8, 8], "w": pa.array([Decimal(10) ** 30] * 4, pa.decimal128(38, 0))})
        session.register("wide", wide)
        query = session.sql("SELECT count(DISTINCT v) AS dv, avg(w) AS a FROM wide")
        plan = query.explain()
        assert "sort" not in plan, plan
        assert pa.table(query.collect()).to_pylist() == [{"dv": 2, "a": 1e30}]


# A query that reads only the distinct aggregate has its other aggregates pruned, and the plan
# is left with that one. The values still go through its set: on one integer key without
# nulls, and for a sum of decimals that a Parquet file stores as integers, every row counted
# before.
def test_a_distinct_aggregate_whose_companions_the_query_does_not_read(tmp_path):
    rows = {"k": [1, 1, 1, 2, 2], "x": [10, 10, 20, 7, 7], "v": [1, 2, 3, 4, 5],
            "d": [Decimal("1.50"), Decimal("1.50"), Decimal("2.25"), Decimal("1.00"), Decimal("1.00")]}
    schema = pa.schema([pa.field("k", pa.int64(), nullable=False), pa.field("x", pa.int64(), nullable=False),
                        pa.field("v", pa.int64(), nullable=False), pa.field("d", pa.decimal128(9, 2), nullable=False)])
    table = pa.table(rows, schema=schema)
    queries = {
        "count(DISTINCT x)": [2, 1],
        "sum(DISTINCT x)": [30, 7],
        "sum(DISTINCT d)": [Decimal("3.75"), Decimal("1.00")],
        "avg(DISTINCT d)": [1.875, 1.0],
        "count(DISTINCT d)": [2, 1],
    }
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        sources = ["t"]
        if os.environ.get("QUIXOTE_TEST_PARQUET"):
            import pyarrow.parquet as pq
            path = tmp_path / "narrow.parquet"
            pq.write_table(table, path, store_decimal_as_integer=True)
            session.register("p", path)
            sources.append("p")
        for source in sources:
            for aggregate, want in queries.items():
                for companion in ("min(v)", "count(v)"):
                    inner = f"SELECT k, {aggregate} AS a, {companion} AS m FROM {source} GROUP BY k"
                    got = pa.table(session.sql(f"SELECT k, a FROM ({inner}) q ORDER BY k").collect())
                    assert got["a"].to_pylist() == want, (source, aggregate, companion)
                    # The same aggregate with its companion read.
                    both = pa.table(session.sql(f"SELECT k, a, m FROM ({inner}) q ORDER BY k").collect())
                    assert both["a"].to_pylist() == want, (source, aggregate, companion)


# SUM and AVG of distinct values are reduced from the sets that the counts use. Tens of
# thousands of distinct values split the sets across contexts on four threads, and a tight
# limit with a spill directory writes them out and reads them back. Checked against DuckDB
# with keys and without. The floats here are multiples of 1/8 and add up exactly in any order;
# the test after this one checks the order of a plain float sum.
@pytest.mark.parametrize(("threads", "limit"), [(1, None), (4, None), (2, "6 MiB")])
def test_sums_and_averages_of_distinct_values_in_split_and_spilled_sets(tmp_path, threads, limit):
    import math
    n = 90_000
    table = pa.table({
        "k": pa.array([None if i % 11 == 3 else i % 5 for i in range(n)], pa.int32()),
        "x": pa.array([None if i % 7 == 1 else (i * 7919) % 30_011 - 15_000 for i in range(n)], pa.int64()),
        "u": pa.array([2**64 - 1 - (i * 31) % 20_011 for i in range(n)], pa.uint64()),
        # Multiples of 1/8 add up exactly in any order.
        "f": pa.array([None if i % 9 == 4 else ((i * 13) % 20_021) / 8 for i in range(n)], pa.float64()),
        "d": pa.array([None if i % 6 == 2 else Decimal((i * 17) % 10_007 - 5_000) / 100 for i in range(n)],
                      pa.decimal128(12, 2)),
        "w": pa.array([Decimal(10) ** 25 + (i * 19) % 9_973 for i in range(n)], pa.decimal128(30, 0)),
        "y": pa.array([i % 100 for i in range(n)], pa.int64()),
    })
    aggregates = ("count(DISTINCT x) AS cx, sum(DISTINCT x) AS sx, avg(DISTINCT x) AS ax, "
                  "sum(DISTINCT u) AS su, avg(DISTINCT u) AS au, sum(DISTINCT f) AS sf, avg(DISTINCT f) AS af, "
                  "sum(DISTINCT d) AS sd, avg(DISTINCT d) AS ad, sum(DISTINCT w) AS sw, avg(DISTINCT w) AS aw, "
                  "sum(y) AS sy, sum(f) AS plain_f, count(*) AS n")
    options = {"memory_limit": limit} if limit else {}
    spill = {"spill_directory": tmp_path.resolve()} if limit else {}
    with make_runtime(cpu_threads=threads, **spill) as runtime, qe.Session(runtime) as session, duckdb.connect() as db:
        db.register("t", table)
        session.register("t", table)
        for sql in (f"SELECT {aggregates} FROM t",
                    f"SELECT k, {aggregates} FROM t GROUP BY k ORDER BY k NULLS LAST"):
            query = session.sql(sql)
            assert "sort" not in query.explain().lower().split("group")[0].split("reduce")[0], sql
            got = pa.table(query.collect(**options)).to_pylist()
            want = db.sql(sql).to_arrow_table().to_pylist()
            assert len(got) == len(want), sql
            for have, expected in zip(got, want):
                for name, value in expected.items():
                    if name == "su":
                        # The engine's unsigned sum wraps at 64 bits, as its plain sum does.
                        assert have[name] == value % 2**64, (sql, name)
                    elif isinstance(value, float):
                        assert math.isclose(have[name], value, rel_tol=1e-12), (sql, name, have[name], value)
                    else:
                        assert have[name] == value, (sql, name, have[name], value)
        if limit:
            assert runtime.stats()["spilled_bytes"] == 0 < runtime.stats()["total_spilled_bytes"]
            assert not list(tmp_path.iterdir())
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


# A plain float sum beside distinct aggregates keeps its rows in order when the sets are
# written out in the middle of the input. One group has 1e16 in its first row and -1e16 and
# 1 in its last two: they add up to 1 in that order, and to 0 if the rows after a flush are
# added among themselves first. One context reads the rows in order.
def test_a_plain_float_sum_keeps_row_order_when_distinct_sets_spill(tmp_path):
    n = 60_000
    plain = [0.0] * n
    plain[0], plain[-2], plain[-1] = 1e16, -1e16, 1.0
    table = pa.table({"k": pa.array([0] * n, pa.int64()),
                      # Every row has its own value, so the set outgrows the limit.
                      "x": pa.array(list(range(n)), pa.int64()),
                      # Multiples of 1/8: the distinct sum is exact in any order.
                      "f": pa.array([(i % 4_001) / 8 for i in range(n)], pa.float64()),
                      "p": pa.array(plain, pa.float64())})
    table = pa.Table.from_batches(table.to_batches(max_chunksize=4096))
    sql = "SELECT k, count(DISTINCT x) AS cx, sum(DISTINCT f) AS sf, sum(p) AS sp FROM t GROUP BY k"
    want = [{"k": 0, "cx": n, "sf": sum(range(4_001)) / 8, "sp": 1.0}]
    with make_runtime(spill_directory=tmp_path.resolve()) as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        assert pa.table(session.sql(sql).collect(max_contexts=1)).to_pylist() == want
        assert runtime.stats()["total_spilled_bytes"] == 0
        assert pa.table(session.sql(sql).collect(max_contexts=1, memory_limit="3 MiB")).to_pylist() == want
        assert runtime.stats()["spilled_bytes"] == 0 < runtime.stats()["total_spilled_bytes"]
        assert not list(tmp_path.iterdir())
        assert runtime.stats()["working_live_bytes"] == runtime.stats()["active_reserved_bytes"] == 0


def test_a_distinct_count_fits_tight_memory_in_a_single_pass():
    # Native partitioned SwissTable distinct sets store only deduplicated (k, x) keys
    # without duplicating aggregate accumulators across distinct values, so 200,000
    # unique (k, x) rows fit inside 12 MiB in a single pass with no sort or retry
    # (including on a non-replayable Arrow stream).
    n = 200_000
    table = pa.table({"k": pa.array([i % 50 for i in range(n)], pa.int64()), "x": pa.array(list(range(n)), pa.int64()),
                      "d": pa.array([Decimal(i % 3000) / 100 for i in range(n)], pa.decimal128(12, 2)),
                      "few": pa.array([i % 10 for i in range(n)], pa.int64())})
    other = pa.table({"k": pa.array(list(range(50)), pa.int64()), "name": [f"n{i}" for i in range(50)]})
    sql = "SELECT k, count(DISTINCT x) AS dx, sum(d) AS td, count(*) AS n FROM t GROUP BY k"
    joined = "SELECT o.name, count(DISTINCT t.x) AS dx, sum(t.d) AS td FROM t JOIN o ON t.k = o.k GROUP BY o.name"
    ordered = lambda rows: sorted(rows, key=lambda row: str(next(iter(row.values()))))

    def run(query, **options):
        result = query.collect(profile=True, **options)
        return ordered(pa.table(result).to_pylist()), [op["name"] for op in result.profile.to_dict()["operators"]]

    with make_runtime(cpu_threads=2) as runtime:
        with qe.Session(runtime, query_memory_limit="512 MiB") as roomy:
            roomy.register("t", table)
            roomy.register("o", other)
            want, operators = run(roomy.sql(sql))
            assert "Sort" not in operators and operators.count("GroupBy") == 1
            assert [row["dx"] for row in want] == [n // 50] * 50
            want_joined, operators = run(roomy.sql(joined))
            assert "Sort" not in operators
            rows, operators = run(roomy.sql(sql), memory_limit="12 MiB")
            assert rows == want and "Sort" not in operators
            rows, operators = run(roomy.sql(joined), memory_limit="15 MiB")
            assert rows == want_joined and "Sort" not in operators
        with qe.Session(runtime, query_memory_limit="12 MiB") as tight:
            tight.register("t", table)
            rows, operators = run(tight.sql(sql))
            assert rows == want and "Sort" not in operators
            with tight.sql(sql).stream() as stream:
                assert ordered(pa.Table.from_batches([pa.record_batch(b) for b in stream]).to_pylist()) == want
            # Even a one-shot Arrow stream succeeds in one pass under 12 MiB.
            one_shot = tight.from_arrow(table).group_by("k").agg(
                qe.col("x").count_distinct().alias("dx"), qe.col("d").sum().alias("td"), qe.count_rows().alias("n"))
            assert ordered(pa.table(one_shot.collect()).to_pylist()) == want
        with qe.Session(runtime, query_memory_limit="6 MiB") as small:
            small.register("t", table)
            rows, operators = run(small.sql("SELECT k, count(DISTINCT few) AS dx, count(*) AS n FROM t GROUP BY k"))
            assert "Sort" not in operators and [row["dx"] for row in rows] == [1] * 50
        with qe.Session(runtime, query_memory_limit="2 MiB") as tiny:
            tiny.register("t", table)
            with pytest.raises(qe.ResourceLimitError):
                tiny.sql(sql).collect()
