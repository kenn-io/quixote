"""Quick calls of public names that otherwise only slow tests use. They run on each version of Python."""
from datetime import date, timedelta
from decimal import Decimal
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

NAN = float("nan")


def test_objects_have_the_public_types():
    runtime = qe.default_runtime()
    assert isinstance(runtime, qe.Runtime) and qe.default_runtime() is runtime
    with qe.Session(runtime) as session:
        session.register("t", pa.table({"k": [1, 1, 2], "v": [1.0, 2.0, 4.0]}))
        query = session.sql("SELECT * FROM t")
        assert isinstance(query, qe.Query) and isinstance(query.schema.fields[0], qe.Field)
        assert isinstance(qe.col("v").sum(), qe.Expr) and isinstance(qe.rows_between(-1, 0), qe.WindowFrame)
        assert isinstance(query.group_by("k"), qe.GroupedQuery)
        result = query.collect(profile=True)
        assert isinstance(result, qe.Result) and isinstance(result.profile, qe.QueryProfile)
        assert result.profile.peak_spilled_bytes == 0 and runtime.stats()["peak_spilled_bytes"] >= 0
        assert result.profile.query_threads >= 1 and result.profile.estimated_cpu_ns == 0  # Three rows need no estimate.
        with query.stream() as stream:
            assert isinstance(stream, qe.Stream) and all(isinstance(batch, qe.Batch) for batch in stream)


def test_join_suffix_and_a_named_limit():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("l", pa.table({"k": [1, 2, 3], "v": [10, 20, 30]}))
        session.register("r", pa.table({"k": [2, 3, 4], "v": [200, 300, 400]}))
        left, right = session.sql("SELECT * FROM l"), session.sql("SELECT * FROM r")
        joined = left.join(right, on="k", suffix="_new").sort("k")
        assert pa.table(joined.collect()).to_pydict() == {"k": [2, 3], "v": [20, 30], "v_new": [200, 300]}
        assert pa.table(left.join(right, on="k", suffix="_new", filter=qe.col("v_new") > 200).collect())["v"].to_pylist() == [30]
        assert pa.table(left.sort("k").limit(n=1, offset=1).collect())["v"].to_pylist() == [20]
        with pytest.raises(TypeError):
            left.join(right, on="k", suffix=1)


def test_a_primary_key_is_not_made_distinct():
    sql = "SELECT id, (SELECT max(v) FROM f WHERE f.k = d.id) AS v FROM d ORDER BY id"
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("f", pa.table({"k": range(300), "v": range(300)}))
        for key, steps in ((None, 1), (["id"], 0)):
            session.register("d", pa.table({"id": [7, 8]}), primary_key=key)
            query = session.sql(sql)
            assert query.explain().count("distinct [") == steps
            assert pa.table(query.collect())["v"].to_pylist() == [7, 8]


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_parquet_columns_by_name(tmp_path):
    pq.write_table(pa.table({"a": [1, 2], "b": ["x", "y"], "c": [0.5, 1.5]}), tmp_path / "t.parquet")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.scan_parquet(tmp_path / "t.parquet", columns=["c", "a"])
        assert pa.table(query.collect()).to_pydict() == {"c": [0.5, 1.5], "a": [1, 2]}
        pq.write_table(pa.table({"b": [b"x"]}), tmp_path / "bytes.parquet")
        assert pa.table(session.scan_parquet(tmp_path / "bytes.parquet", binary_as_string=True).collect()).to_pydict() == {"b": ["x"]}
        both = session.scan_parquet([tmp_path / "t.parquet", tmp_path / "bytes.parquet"], columns=["a"], union_by_name=True)
        assert pa.table(both.collect()).to_pydict() == {"a": [1, 2, None]}
        (tmp_path / "year=2024").mkdir()
        (tmp_path / "bytes.parquet").rename(tmp_path / "year=2024/bytes.parquet")
        found = session.scan_parquet(tmp_path / "year=2024", columns=["year"], hive_partitioning=True)
        assert pa.table(found.collect()).to_pydict() == {"year": [2024]}
        bloom = tmp_path / "bloom.parquet"
        query.sink_parquet(bloom, bloom_filter_columns=["a"], bloom_filter_false_positive_ratio=0.01, bloom_filter_max_bytes=1024)
        assert pa.table(session.scan_parquet(bloom).collect()).to_pydict() == {"c": [0.5, 1.5], "a": [1, 2]}


def test_statistics_of_pairs():
    y, x = qe.col("y"), qe.col("x")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.table({"y": [1.0, 2.0, 6.0, None], "x": [0.0, 1.0, 2.0, 9.0]}))
        result = pa.table(query.select(y.corr(x).alias("r"), y.covar_pop(x).alias("c")).collect()).to_pylist()
    assert result == [{"r": pytest.approx(5 / 28**0.5), "c": pytest.approx(5 / 3)}]


def test_the_remainder_has_the_sign_of_the_number():
    v = qe.col("v")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.table({"v": [-7, 7, None]}))
        assert pa.table(query.select(v.modulo(3).alias("a"), v.modulo(-3).alias("b")).collect()).to_pydict() == {"a": [-1, 1, None], "b": [-1, 1, None]}


def test_rows_without_their_equals_and_in_time():
    v = qe.col("v")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.table({"t": pa.array([10, 11, 13], pa.timestamp("s", "UTC")), "v": [1, 1, 2]}))
        assert query.schema.fields[0].type.tz == "UTC"
        assert sorted(pa.table(query.select("v").distinct().collect())["v"].to_pylist()) == [1, 2]
        one = query.filter(v == 1).select("v").limit(1)
        assert pa.table(query.select("v").except_(one, all=True).collect())["v"].to_pylist() == [1, 2]
        assert pa.table(query.select(v.last(order_by="t").alias("x")).collect())["x"].to_pylist() == [2]
        # One and a half units reach one unit.
        for direction, found in (("backward", [None, 1, None]), ("forward", [1, 1, None])):
            joined = query.select("t").asof_join(query.limit(1, offset=1), "t", within=(1500, "millisecond"), direction=direction)
            assert pa.table(joined.collect())["v"].to_pylist() == found


def test_an_element_of_a_list():
    v = qe.col("v")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(pa.table({"v": [[1, 2], [], None]}))
        assert pa.table(query.select(v[0].alias("a"), v[-1].alias("b")).collect()).to_pydict() == {"a": [1, None, None], "b": [2, None, None]}
        with pytest.raises(TypeError):
            v["0"]


def test_python_frames():
    t = pa.table({"id": [1, 2, 3, 4, 5], "k": [1, 1, 2, 4, 7], "v": [10, None, 30, 40, 50],
                  "d": [date(2024, 1, 31), date(2024, 2, 29), date(2024, 3, 1), date(2024, 3, 7), date(2024, 5, 1)],
                  "m": pa.array([Decimal("0.1"), Decimal("0.2"), Decimal("0.3"), Decimal("0.4"), Decimal("0.6")])})
    v = qe.col("v")

    def window(expression, frame, order_by="id"):
        with make_runtime() as runtime, qe.Session(runtime) as session:
            query = session.from_arrow(t).window(expression.alias("out"), order_by=order_by, frame=frame)
            return pa.table(query.sort("id").collect())["out"].to_pylist()

    assert window(v.sum(), qe.rows_between(-1, 0)) == [10, 10, 30, 70, 90]
    assert window(v.sum(), qe.rows_between(None, None)) == [130] * 5
    assert window(v.sum(), qe.rows_between(-1, 1, exclude="current_row")) == [None, 40, 40, 80, 40]
    assert window(qe.count_rows(), qe.groups_between(-1, 0), "k") == [2, 2, 3, 2, 2]
    assert window(qe.count_rows(), qe.range_between(-2, 0), "k") == [2, 2, 3, 2, 1]
    assert window(qe.count_rows(), qe.range_between(Decimal("-0.1"), 0), "m") == [1, 2, 2, 2, 1]
    assert window(qe.count_rows(), qe.range_between(-timedelta(days=7), 0), "d") == [1, 1, 2, 3, 1]
    assert window(qe.count_rows(), qe.range_between((-1, "month"), None), "d") == [5, 5, 4, 4, 1]
    assert window(v.first_value(), qe.rows_between(-1, None)) == [10, 10, None, 30, 40]
    assert window(v.first_value(ignore_nulls=True), qe.rows_between(-1, None)) == [10, 10, 30, 30, 40]
    assert window(v.last_value(ignore_nulls=True), None) == [10, 10, 30, 40, 50]
    assert window(v.nth_value(3), None) == [None, None, 30, 30, 30]
    assert window(v.nth_value(2, ignore_nulls=True), None) == [None, None, 30, 30, 30]
    assert window(v.lag(ignore_nulls=True), None) == [None, 10, 10, 30, 40]
    assert window(v.lead(2, default=0, ignore_nulls=True), None) == [40, 40, 50, 0, 0]
    assert window(v.count_distinct(), qe.rows_between(-2, 0)) == [1, 1, 2, 2, 3]
    assert window(v.stddev_pop(), qe.rows_between(-1, 0)) == [0.0, 0.0, 0.0, 5.0, 5.0]
    assert window(v.any_value(), qe.rows_between(0, 1)) == [10, 30, 30, 40, 50]

    for frame, order_by, error in [
        (lambda: qe.rows_between("a", 0), "id", TypeError),
        (lambda: qe.rows_between(-1.5, 0), "id", TypeError),
        (lambda: qe.rows_between(-1, 0, exclude="row"), "id", ValueError),
        (lambda: qe.range_between(-1, 0), ["id", "k"], ValueError),
        (lambda: qe.range_between((-1, "fortnight"), 0), "d", ValueError),
        (lambda: qe.range_between((0, "fortnight"), 0), "d", ValueError),
        (lambda: qe.range_between((-1, "day"), 0), "id", TypeError),
        (lambda: qe.range_between(NAN, 0), "id", ValueError),
        (lambda: qe.range_between(-0.1, 0), "m", TypeError),
    ]:
        with pytest.raises(error):
            window(v.sum(), frame(), order_by)
    with pytest.raises(ValueError):
        window(v.nth_value(0), None)


def test_a_program_in_sancho_takes_a_value_from_a_file():
    program = 'use one from "a"\n\ninput t\n  x : int\n\ntable r: each row of t\n  y = x + one\n'
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", pa.table({"x": [1, 2]}))
        assert session.sancho(program, files={"a": "let one = 1\n"}).to_arrow()["y"].to_pylist() == [2, 3]
        assert session.check_sancho(program, files={"a": "let one = 1 +\n"})[0]["file"] == "a"


def test_a_value_of_a_wrong_type_is_named():
    x, by_time = qe.col("x"), qe.col("t").time_bucket
    total = x.sum().alias("s")
    with make_runtime() as runtime, qe.Session(runtime) as session:
        q = session.from_arrow(pa.table({"t": [1, 2], "x": [1.0, 2.0]}))
        for call, message in [
            (lambda: q.window([total]), "argument of its own"), (lambda: q.window(total, "x"), "argument of its own"),
            (lambda: q.window_join(q, [total], start=None, end=None, on="t"), "argument of its own"),
            (lambda: x.ewm_mean(span="3"), "span must be"), (lambda: x.ewm_mean(alpha=[1]), "alpha must be"),
            (lambda: x.ewm_mean(half_life=("1", "day")), "count, unit"), (lambda: by_time((1, 2)), "count, unit"),
            (lambda: q.fill_gaps("t", every=("day", 1)), "count, unit"), (lambda: qe.range_between((1, None), 0), "count, unit"),
            (lambda: qe.rows_between(-1, 0, exclude=1), "exclude must be"),
        ]:  # fmt: skip
            with pytest.raises(TypeError, match=message):
                call()
