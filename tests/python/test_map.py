"""Arrow maps as query payloads and expressions."""
import duckdb
import pyarrow as pa
import pytest
import quixote as qe


def test_map_slice_stream_and_lookup():
    typ = pa.map_(pa.string(), pa.list_(pa.int64()), keys_sorted=True)
    values = pa.array([[("unused", [])], None, [], [("a", [1, None]), ("b", None)]], typ).slice(1)
    batch = pa.record_batch({"m": values, "k": ["a", None, "a"]})
    m, k = qe.col("m"), qe.col("k")
    with qe.Runtime() as rt, qe.Session(rt) as session:
        plan = session.from_arrow(batch)
        native = plan.schema.fields[0].type
        assert native == qe.Type.map(qe.Type.utf8, qe.Type.list(qe.Type.int64), keys_sorted=True)
        assert native.id == qe.TypeId.MAP and native.keys_sorted
        assert not native.key_field.nullable and native.item_field.nullable
        out = pa.table(plan.stream())["m"].chunk(0)
        assert out.equals(values) and out.offset == values.offset
        for a, b in zip(out.buffers(), values.buffers(), strict=True):
            if b is not None and b.size:
                assert a.address == b.address
        reader = pa.RecordBatchReader.from_batches(batch.schema, [batch.slice(0, 0), batch])
        q = session.from_arrow(reader)
        assert pa.table(q.union_all(q).collect()).equals(pa.Table.from_batches([batch, batch]))
        got = pa.table(plan.select(m.map_keys().alias("keys"), m.map_values().alias("vals"),
                                   m.map_get(k).alias("hit"), m.map_get("z").alias("miss"),
                                   m.list_length().alias("n")).collect()).to_pydict()
        assert got == {"keys": [None, [], ["a", "b"]], "vals": [None, [], [[1, None], None]],
                       "hit": [None, None, [1, None]], "miss": [None] * 3, "n": [None, 0, 2]}


def test_duplicate_arrow_keys_keep_order_and_first_match():
    batch = pa.table({"m": pa.array([[("x", 10), ("x", 20)]], pa.map_(pa.string(), pa.int64()))})
    with qe.Runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(batch)
        m = qe.col("m")
        assert pa.table(q.select(m, m.map_get("x").alias("v"), m.map_get(None).alias("absent")).collect()).to_pydict() == {
            "m": [[("x", 10), ("x", 20)]], "v": [10], "absent": [None]}


def test_map_relations_and_nulls():
    typ = pa.map_(pa.string(), pa.int64())
    data = pa.table({"i": [0, 1, 2, 3], "m": pa.array([None, [], [("a", None)], [("x", 2)]], typ),
                     "v": pa.array([[], None, [("a", None)], [("x", 3)]], typ)})
    m, v = qe.col("m"), qe.col("v")
    with qe.Runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(data.to_batches()[0])
        out = pa.table(q.select(m == v, m != v, m.is_null(), m.is_not_null(), qe.coalesce(m, v),
                                qe.null_if(m, v), qe.if_else(m.is_null(), v, m)).collect())
        assert [a.to_pylist() for a in out.columns] == [
            [None, None, True, False], [None, None, False, True], [True, False, False, False],
            [False, True, True, True], [[], [], [("a", None)], [("x", 2)]],
            [None, [], None, [("x", 2)]], [[], [], [("a", None)], [("x", 2)]]]
        assert pa.table(q.filter(m.is_not_null()).sort(qe.SortKey("i", descending=True)).limit(2).collect()).equals(
            data.take([3, 2]))
        grouped = pa.table(q.group_by("i").agg(m.count().alias("n"), m.any_value().alias("m")).sort("i").collect())
        assert grouped["m"].equals(data["m"]) and grouped["n"].to_pylist() == [0, 1, 1, 1]
        window = pa.table(q.window(qe.row_number().alias("n"), qe.rank().alias("r"), qe.dense_rank().alias("d"),
                                   m.lag().alias("p"), m.lead().alias("f"), order_by="i").sort("i").collect())
        assert window["p"].to_pylist() == [None, None, [], [("a", None)]]
        assert window["f"].to_pylist() == [[], [("a", None)], [("x", 2)], None]
        assert all(window[c].to_pylist() == [1, 2, 3, 4] for c in ["n", "r", "d"])


@pytest.mark.parametrize("how", ["inner", "left", "right", "full", "semi", "anti", "cross"])
def test_map_join(how):
    data = pa.table({"i": [1, 2], "m": pa.array([[("a", 3)], None], pa.map_(pa.string(), pa.int64()))})
    other = pa.table({"j": [2, 3]})
    with qe.Runtime() as rt, qe.Session(rt) as s, duckdb.connect(config={"threads": 1}) as db:
        db.register("l", data)
        db.register("r", other)
        args = {} if how == "cross" else {"left_on": "i", "right_on": "j"}
        got = pa.table(s.from_arrow(data).join(s.from_arrow(other), how=how, **args).collect())
        sql = f"select * from l {how} join r" + ("" if how == "cross" else " on i=j")
        ref = db.sql(sql).to_arrow_table()
        assert sorted(got.to_pylist(), key=repr) == sorted(ref.to_pylist(), key=repr)


def test_map_conditional_relaxes_value_nullability_and_sortedness():
    plain = pa.map_(pa.string(), pa.int64())
    sorted_required = pa.map_(pa.string(), pa.field("value", pa.int64(), nullable=False), keys_sorted=True)
    data = pa.record_batch({"a": pa.array([[("a", 1)], None], sorted_required),
                            "b": pa.array([[], [("b", None)]], plain)})
    with qe.Runtime() as rt, qe.Session(rt) as s:
        q = s.from_arrow(data)
        out = pa.table(q.select(qe.coalesce(qe.col("a"), qe.col("b"))).collect())[0]
        assert out.type == plain and out.to_pylist() == [[("a", 1)], [("b", None)]]
