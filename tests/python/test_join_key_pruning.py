"""Reuse matched key values without changing the rows or the output fields."""
import math
import os
import threading
from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa
import pytest

import quixote as qe
import _quixote_test as support
from runtime_factory import make_runtime


def test_inner_key_aliases_share_storage_after_residual_and_duplicate_matches():
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        session.register("sales", pa.table({"fk": [1, 2, None, 2, 7, 2], "qty": [1, 3, 8, 4, 3, 8]}))
        session.register("rates", pa.table({"id": [2, 1, 2], "cost": [4, 7, 1]}))
        query = session.sql("""
            SELECT fk, id, qty, cost FROM sales JOIN rates ON fk = id AND qty > cost
        """)
        rows = pa.table(query.collect())
        assert runtime.stats()["working_live_bytes"] == 0
    assert rows.to_pydict() == {"fk": [2, 2, 2, 2], "id": [2, 2, 2, 2],
                                "qty": [3, 4, 8, 8], "cost": [1, 1, 4, 1]}
    for batch in rows.to_batches():
        assert batch.column(0).buffers()[1].address == batch.column(1).buffers()[1].address


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
def test_filter_through_build_key_alias_prunes_original_probe(tmp_path):
    import pyarrow.parquet as pq

    path = tmp_path / "items.parquet"
    pq.write_table(pa.table({"item": [1, 2, 3, 3, 5, 6], "qty": [1, 2, 3, 4, 5, 6]}),
                   path, row_group_size=2)
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        items = session.scan_parquet(path)
        prices = session.from_arrow(pa.table({"id": [1, 2, 3, 3, 5, 6], "price": [4, 3, 2, 5, 8, 10]}))
        selected = session.from_arrow(pa.table({"pick": [3]}))
        joined = items.join(prices, left_on="item", right_on="id").select(
            qe.col("id").alias("code"), "qty", "price")
        result = (joined.join(selected, left_on="code", right_on="pick")
                  .group_by("code").agg((qe.col("price") * qe.col("qty")).sum().alias("value"))
                  .collect(profile=True))
        assert pa.table(result).to_pydict() == {"code": [3], "value": [49]}
        scan, = (op for op in result.profile.operators if op["name"] == "ParquetScan")
        assert scan["row_groups_pruned"] == 2


def test_equal_float_keys_keep_each_sign():
    with make_runtime() as runtime, qe.Session(runtime) as session:
        left = session.from_arrow(pa.table({"k": [-0.0]}))
        right = session.from_arrow(pa.table({"k": [0.0]}))
        row, = pa.table(left.join(right, left_on="k", right_on="k").collect()).to_pylist()
        assert math.copysign(1, row["k"]) == -1
        assert math.copysign(1, row["k_right"]) == 1


@pytest.mark.parametrize("empty", [False, True])
def test_composite_lookup_with_outer_and_membership_joins(empty):
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        session.register("sales", pa.table({"fk": [1, 2, 2, 2, 2, None], "zone": [1, 2, 2, 3, 1, 1]}))
        rates = pa.table({"id": [1, 2, 2], "area": [1, 2, 3], "rate": [5, 7, 9]})
        session.register("rates", rates.slice(0, 0) if empty else rates, primary_key=["id", "area"])
        session.register("allowed", pa.table({"id": [2, 2, None]}))
        session.register("blocked", pa.table({"area": [3, None]}))
        rows = session.sql("""
            SELECT s.fk, r.id, r.area, count(*) AS n
            FROM sales s LEFT JOIN rates r ON s.fk = r.id AND s.zone = r.area
            WHERE EXISTS (SELECT 1 FROM allowed a WHERE a.id = s.fk)
              AND NOT EXISTS (SELECT 1 FROM blocked b WHERE b.area = r.area)
            GROUP BY s.fk, r.id, r.area ORDER BY r.area NULLS LAST
        """).collect()
        assert pa.table(rows).to_pydict() == (
            {"fk": [2], "id": [None], "area": [None], "n": [4]} if empty else
            {"fk": [2, 2], "id": [2, None], "area": [2, None], "n": [2, 1]})


@pytest.mark.parametrize("active", [1, 7])
def test_selective_lookup_restricts_both_sides_of_a_multikey_join(active):
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        session.register("sites", pa.table({"site": [1, 2], "active": [1, 0]}), primary_key=["site"])
        session.register("staff", pa.table({"code": [1, 2, 3, 5], "office": [1, 2, 2, 1]}),
                         primary_key=["code"])
        session.register("accounts", pa.table({"num": [1, 2, 3, 4, 5], "dept": [1, 2, 1, 2, None]}),
                         primary_key=["num"])
        session.register("tickets", pa.table({"ref": [3, 1, 3, 1, 5, 1, 2, 6, 7, 4],
                                              "bill": [1, 1, 2, 1, 1, 2, 2, 3, 3, 4]}))
        query = session.sql(f"""
            SELECT ref, code FROM tickets, staff, accounts, sites
            WHERE dept = office AND office = site AND ref = code AND active = {active} AND num = bill
            ORDER BY ref
        """)
        result = query.collect(profile=True)
        expected = [1, 1, 5] if active == 1 else []
        assert pa.table(result).to_pydict() == {"ref": expected, "code": expected}
        ops = result.profile.operators
        assert sum(op["name"] == "TableScan" for op in ops) == 4
        # At most two staff and two accounts belong to an active site.
        assert max(op["build_rows"] for op in ops if op["name"] == "HashJoin") <= 2


def test_shared_join_readers_keep_different_key_aliases_and_metadata():
    left = pa.table({"a": ["x", None, "x", "y"], "units": [3, 9, 2, 1]})
    right = pa.table([["x", "y"], [4, 7]], schema=pa.schema([
        pa.field("b", pa.string(), nullable=False, metadata={b"source": b"rates"}),
        pa.field("rate", pa.int64()),
    ]))
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        joined = session.from_arrow(left).join(session.from_arrow(right), left_on="a", right_on="b")
        totals = joined.group_by("a").agg((qe.col("units") * qe.col("rate")).sum().alias("total"))
        query = joined.select("b").join(totals, left_on="b", right_on="a").select("b", "total")
        rows = pa.table(query.collect())
        assert runtime.stats()["working_live_bytes"] == 0
    assert rows.schema.field("b").equals(right.schema.field("b"), check_metadata=True)
    assert rows.to_pydict() == {"b": ["x", "x", "y"], "total": [20, 20, 7]}


def test_cancel_shared_join_source_during_pull():
    entered, settle, released = threading.Event(), threading.Event(), threading.Event()

    def pull():
        entered.set()
        settle.wait()
        return pa.record_batch({"k": [1]})

    class Producer:
        def __arrow_c_stream__(self, requested_schema=None):
            return support.stream(pa.schema([("k", pa.int64())]), pull, released.set)

    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        shared = session.from_arrow(Producer())
        query = shared.join(shared, on="k")
        with ThreadPoolExecutor(max_workers=1) as workers:
            result = workers.submit(query.collect)
            result.add_done_callback(lambda _: entered.set())
            try:
                entered.wait()
                session.cancel()
            finally:
                settle.set()
            with pytest.raises(qe.CancelledError):
                result.result()
        assert released.is_set()
        assert runtime.stats()["active_reserved_bytes"] == 0
