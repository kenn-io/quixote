"""What SQL in a session does to names that Python registered, how it reads Parquet files with constants, and a cast in Python that
does not round as SQL does. The answers of SQL are in tests/sql."""
from datetime import date, timedelta
from decimal import Decimal
import gc
import os
import weakref

import pyarrow as pa
import pytest
import quixote as qe
from runtime_factory import make_runtime


@pytest.fixture
def session():
    with make_runtime(cpu_threads=2, io_threads=1) as runtime, qe.Session(runtime) as s:
        yield s


def rows(session, sql):
    return pa.table(session.sql(sql).collect()).to_pylist()


def test_temporary_ddl_replaces_registered_query(session):
    session.register("r", session.from_arrow(pa.record_batch({"x": [11]})))
    with pytest.raises(ValueError, match="already exists"):
        session.execute("CREATE TEMP TABLE r AS SELECT 22 AS x")
    session.execute("CREATE OR REPLACE TEMP TABLE r AS SELECT 33 AS x")
    assert rows(session, "SELECT x FROM temp.r") == [{"x": 33}]
    session.execute("DROP TABLE r")
    assert "r" not in session.tables()


def test_register_replaces_visible_name_across_kinds(session):
    session.register("r", session.from_arrow(pa.record_batch({"x": [1]})))
    session.register("r", pa.table({"x": [2]}))
    assert [n for n in session.tables() if n == "r"] == ["r"]
    assert rows(session, "SELECT x FROM r") == [{"x": 2}]
    session.register("r", session.from_arrow(pa.record_batch({"x": [3]})))
    assert [n for n in session.tables() if n == "r"] == ["r"]
    assert rows(session, "SELECT x FROM r") == [{"x": 3}]
    session.register("q", session.from_arrow(pa.record_batch({"x": [3]})))
    assert rows(session, "SELECT x FROM temp.q") == [{"x": 3}]
    session.execute("DROP TABLE q")
    assert "q" not in session.tables()


def test_close_rejects_registration_and_releases_entries():
    class Producer:
        def __init__(self, table):
            self.table = table

        def __arrow_c_array__(self, requested_schema=None):
            return self.table.to_batches()[0].__arrow_c_array__(requested_schema)

    producer = Producer(pa.table({"x": [1]}))
    alive = weakref.ref(producer)
    with make_runtime() as runtime:
        s = qe.Session(runtime)
        bound = s.from_arrow(pa.record_batch({"x": [1]}))
        s.register("p", producer)
        del producer
        s.close()
        gc.collect()
        assert alive() is None
        with pytest.raises(ValueError, match="closed"):
            s.register("new", bound)
        assert s.tables() == []


def test_release_that_closes_the_session_during_register():
    with make_runtime() as runtime:
        s = qe.Session(runtime)

        class ClosesOnRelease:
            def __arrow_c_array__(self, requested_schema=None):
                return pa.record_batch({"x": [1]}).__arrow_c_array__(requested_schema)

            def __del__(self):
                s.close()

        s.register("p", s.from_arrow(ClosesOnRelease()))
        gc.collect()
        # Replacing "p" releases the old producer outside the catalog lock; it closes the session.
        s.register("p", pa.table({"x": [2]}))
        gc.collect()
        assert s.tables() == []
        with pytest.raises(ValueError, match="closed"):
            s.register("q", pa.table({"x": [3]}))


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_constant_folding_enables_parquet_row_group_pruning(tmp_path):
    import pyarrow.parquet as pq

    path = tmp_path / "folded_prune.parquet"
    pq.write_table(
        pa.table({
            "x": pa.array([1, 2, 100, 110], type=pa.int64()),
            "d": pa.array(
                [Decimal("0.01"), Decimal("0.02"), Decimal("0.06"), Decimal("0.07")],
                pa.decimal128(15, 2),
            ),
            "s": pa.array(["alpha", "beta", "zebra", "zz"], type=pa.string()),
            "dt": pa.array(
                [date(2024, 1, 1), date(2024, 1, 2), date(2024, 7, 1), date(2024, 7, 2)],
                type=pa.date32(),
            ),
        }),
        path,
        row_group_size=2,
        write_statistics=True,
    )
    with make_runtime(cpu_threads=2, io_threads=1) as rt, qe.Session(rt) as s:
        s.register("pq_tbl", s.scan_parquet(path))
        for sql, want_x in [
            ("SELECT x FROM pq_tbl WHERE x >= 50 + 50 ORDER BY x", [100, 110]),
            ("SELECT x FROM pq_tbl WHERE d >= 0.06 - 0.01 AND d <= 0.06 + 0.01 ORDER BY x", [100, 110]),
            ("SELECT x FROM pq_tbl WHERE d < 1 - 0.96 ORDER BY x", [1, 2]),
            ("SELECT x FROM pq_tbl WHERE s = LOWER('ZEBRA')", [100]),
            ("SELECT x FROM pq_tbl WHERE dt >= DATE '2024-01-01' + INTERVAL '150' DAY ORDER BY x", [100, 110]),
        ]:
            result = s.sql(sql).collect(profile=True)
            assert pa.table(result)["x"].to_pylist() == want_x
            scan = next(op for op in result.profile.operators if op["name"] == "ParquetScan")
            assert scan["row_groups_total"] == 2 and scan["row_groups_pruned"] == 1, sql


@pytest.mark.skipif(not os.getenv("QUIXOTE_TEST_PARQUET"), reason="requires Parquet")
def test_between_enables_parquet_pruning_page_index_and_fused_q6(tmp_path):
    import pyarrow.parquet as pq

    # Multi-row-group, multi-page Parquet file with statistics and page indexes.
    path = tmp_path / "between_prune.parquet"
    n = 1024
    pq.write_table(
        pa.table({
            "i32": pa.array(list(range(n)), type=pa.int32()),
            "i64": pa.array(list(range(n)), type=pa.int64()),
            "d": pa.array([Decimal(i) / Decimal(100) for i in range(n)], pa.decimal128(15, 2)),
            "dt": pa.array([date(2024, 1, 1) + timedelta(days=i) for i in range(n)], type=pa.date32()),
            "s": pa.array([f"k{i:04d}" for i in range(n)], type=pa.string()),
            "ls": pa.array([f"k{i:04d}" for i in range(n)], type=pa.large_string()),
        }),
        path,
        row_group_size=512,
        max_rows_per_page=128,
        write_batch_size=128,
        use_dictionary=False,
        write_statistics=True,
        write_page_index=True,
        store_decimal_as_integer=True,
        compression="NONE",
    )
    with make_runtime(cpu_threads=2, io_threads=1) as rt, qe.Session(rt) as s:
        s.register("bt", s.scan_parquet(path))
        for sql, want in [
            ("SELECT i32 FROM bt WHERE i32 BETWEEN 700 AND 702 ORDER BY i32", [700, 701, 702]),
            ("SELECT i32 FROM bt WHERE i32 BETWEEN SYMMETRIC 702 AND 700 ORDER BY i32", [700, 701, 702]),
            ("SELECT i32 FROM bt WHERE i64 BETWEEN 700 AND 702 ORDER BY i32", [700, 701, 702]),
            ("SELECT i32 FROM bt WHERE d BETWEEN 7.01 - 0.01 AND 7.01 + 0.01 ORDER BY i32", [700, 701, 702]),
            ("SELECT i32 FROM bt WHERE d BETWEEN 7.005 AND 7.025 ORDER BY i32", [701, 702]),
            ("SELECT i32 FROM bt WHERE dt BETWEEN DATE '2024-01-01' + INTERVAL '700' DAY AND DATE '2024-01-01' + INTERVAL '702' DAY ORDER BY i32", [700, 701, 702]),
            ("SELECT i32 FROM bt WHERE s BETWEEN 'k0700' AND 'k0702' ORDER BY i32", [700, 701, 702]),
            ("SELECT i32 FROM bt WHERE ls BETWEEN 'k0700' AND 'k0702' ORDER BY i32", [700, 701, 702]),
            ("SELECT i32 FROM bt WHERE i32 BETWEEN 700.5 AND 702.5 ORDER BY i32", [701, 702]),
        ]:
            res = s.sql(sql).collect(profile=True)
            assert pa.table(res)["i32"].to_pylist() == want, sql
            scan = next(op for op in res.profile.operators if op["name"] == "ParquetScan")
            assert scan["row_groups_total"] == 2 and scan["row_groups_pruned"] == 1, sql
            assert scan["pages_pruned"] > 0, sql

        # An error counts unless another condition drops all rows. Pruning must not hide that of BETWEEN itself.
        assert s.sql("SELECT i32 FROM bt WHERE 1 % 0 = 0 AND i32 BETWEEN 702 AND 700").collect().num_rows == 0
        for bad_sql in [
            "SELECT i32 FROM bt WHERE 1 % 0 = 0 AND i32 BETWEEN 700 AND 702",
            "SELECT i32 FROM bt WHERE i32 BETWEEN 702 AND (1 % 0)",
            "SELECT i32 FROM bt WHERE (i32 BETWEEN 700 AND 702 AND 1 % 0 = 0) OR i32 = 5",
        ]:
            with pytest.raises(ValueError):
                s.sql(bad_sql).collect()

    # SQL TPC-H Q06 shape with BETWEEN hits the fused FilterAggregate.PartialSum fast path
    # and prunes disjoint row groups.
    q6_path = tmp_path / "q6_between.parquet"
    pq.write_table(
        pa.table({
            "l_shipdate": pa.array(
                [date(1993, 6, 1)] * 64 + [date(1994, 6, 1)] * 64,
                type=pa.date32(),
            ),
            "l_discount": pa.array(
                [Decimal("0.06")] * 64 + [Decimal("0.04")] * 32 + [Decimal("0.06")] * 32,
                pa.decimal128(15, 2),
            ),
            "l_quantity": pa.array(
                [Decimal("10.00")] * 128,
                pa.decimal128(15, 2),
            ),
            "l_extendedprice": pa.array(
                [Decimal("100.00")] * 128,
                pa.decimal128(15, 2),
            ),
        }),
        q6_path,
        row_group_size=64,
        write_statistics=True,
        store_decimal_as_integer=True,
        use_dictionary=False,
        compression="NONE",
    )
    with make_runtime(cpu_threads=1, io_threads=1) as rt, qe.Session(rt) as s:
        s.register("lineitem", s.scan_parquet(q6_path))
        res = s.sql("""
            SELECT sum(l_extendedprice * l_discount) AS revenue
            FROM lineitem
            WHERE l_shipdate >= DATE '1994-01-01'
              AND l_shipdate < DATE '1994-01-01' + INTERVAL '1' YEAR
              AND l_discount BETWEEN 0.06 - 0.01 AND 0.06 + 0.01
              AND l_quantity < 24
        """).collect(profile=True)
        assert pa.table(res).to_pydict() == {"revenue": [Decimal("192.0000")]}
        scan = next(op for op in res.profile.operators if op["name"] == "ParquetScan")
        assert scan["row_groups_total"] == 2 and scan["row_groups_pruned"] == 1
        assert any(span["name"] == "FilterAggregate.PartialSum" for span in res.profile.spans)


def test_a_column_that_is_not_null_says_so_in_arrow(session):
    session.execute("CREATE TABLE t (i INTEGER, n BIGINT NOT NULL)")
    schema = pa.table(session.sql("SELECT * FROM t").collect()).schema
    assert schema.field("i").nullable and not schema.field("n").nullable


def test_python_casts_can_cut_what_sql_rounds():
    numbers = pa.table({
        "d": pa.array([178.38, 0.29, 17.999, 3.5, -2.5], pa.float64()),
        "dec2": pa.array([Decimal("2.50"), Decimal("3.50"), Decimal("-2.50"), Decimal("0.00"), Decimal("1.99")], pa.decimal128(12, 2)),
        "dec3": pa.array([Decimal("178.380"), Decimal("0.290"), Decimal("-1.999"), Decimal("0.000"), Decimal("1.000")], pa.decimal128(12, 3)),
    })
    got = pa.table(qe.from_arrow(numbers).select(
        qe.col("d").cast(qe.Type.decimal128(12, 2), rounding="truncate").alias("d_dec"),
        qe.col("d").cast(qe.Type.int64, rounding="truncate").alias("d_i64"),
        qe.col("dec2").cast(qe.Type.int64, rounding="truncate").alias("dec2_i64"),
        qe.col("dec3").cast(qe.Type.decimal128(12, 1), rounding="truncate").alias("dec3_dec1"),
    ).collect()).to_pydict()
    assert got["d_dec"][1:3] == [Decimal("0.28"), Decimal("17.99")]
    assert got["d_i64"] == [178, 0, 17, 3, -2]
    assert got["dec2_i64"] == [2, 3, -2, 0, 1]
    assert got["dec3_dec1"][:3] == [Decimal("178.3"), Decimal("0.2"), Decimal("-1.9")]
    with pytest.raises(ValueError):
        qe.from_arrow(pa.table({"s": ["2.5"]})).select(qe.col("s").cast(qe.Type.int32)).collect()
