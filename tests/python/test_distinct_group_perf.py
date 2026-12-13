import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.mark.parametrize("text_type", [pa.string(), pa.large_string()])
def test_distinct_operands_on_sliced_composite_groups(text_type):
    # Zero and the null key have the same stored integer lane. A later
    # batch adds the null group and revisits both non-null groups.
    batch = pa.record_batch({
        "k": pa.array([9, 0, 0, 0, 0, None, None, 0, 0], pa.int32()),
        "s": pa.array(["skip", "", "", "", None, "", "", "", None], text_type),
        "x": [99, 2, 2, -3, None, 2, 4, 2, None],
        "y": pa.array(["skip", "a", "a", "b", "", None, "b", None, ""], text_type),
    })
    table = pa.Table.from_batches([batch.slice(1, 4), batch.slice(5)])
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        reductions = ("count(DISTINCT x) AS cx, sum(DISTINCT x) AS sx, avg(DISTINCT x) AS ax, "
                      "count(DISTINCT y) AS cy, count(*) AS n")
        grouped = session.sql(f"SELECT k, s, {reductions} FROM t GROUP BY k, s ORDER BY k NULLS LAST, s NULLS LAST")
        assert pa.table(grouped.collect()).to_pydict() == {
            "k": [0, 0, None], "s": ["", None, ""], "cx": [2, 0, 2],
            "sx": [-1, None, 6], "ax": [-0.5, None, 3.0], "cy": [2, 1, 1], "n": [4, 2, 2],
        }
        assert pa.table(session.sql(f"SELECT {reductions} FROM t").collect()).to_pydict() == {
            "cx": [3], "sx": [3], "ax": [1.0], "cy": [3], "n": [8],
        }
        assert pa.table(session.sql(f"SELECT {reductions} FROM t WHERE k = 9").collect()).to_pydict() == {
            "cx": [0], "sx": [None], "ax": [None], "cy": [0], "n": [0],
        }


def test_distinct_text_and_expression_across_batches():
    # Revisit the same strings with different case after partitioning.
    # The empty string is much more frequent than any of the other values.
    n = 18_001
    batches = [pa.record_batch({"s": [prefix + str(i) for i in range(n)] + [""] * 1000 + [None]})
               for prefix in ("K", "k", "K")]
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        session.register("t", pa.Table.from_batches(batches))
        query = session.sql("SELECT count(DISTINCT s) AS raw, count(DISTINCT lower(s)) AS folded, "
                            "count(*) AS n FROM t")
        assert pa.table(query.collect()).to_pydict() == {
            "raw": [2 * n + 1], "folded": [n + 1], "n": [3 * (n + 1001)],
        }


@pytest.mark.parametrize("cancel", [False, True])
def test_distinct_spill_with_large_values(tmp_path, cancel):
    # Each value exceeds a spill frame's byte target. Repeating the first
    # after a flush must not add it to the count again.
    schema = pa.schema([("s", pa.large_string()), ("x", pa.int64())])
    with make_runtime(spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        def batches():
            for i in range(12):
                yield pa.record_batch([[str(i) * (32 << 10)], [i]], schema)
            assert runtime.stats()["spilled_bytes"] > 0
            if cancel:
                session.cancel()
            yield pa.record_batch([["0" * (32 << 10)], [0]], schema)

        source = pa.RecordBatchReader.from_batches(schema, batches())
        query = session.from_arrow(source).group_by().agg(
            qe.col("s").count_distinct().alias("c"), qe.col("x").sum().alias("sx"), qe.count_rows().alias("n"))
        with query.stream(memory_limit="1 MiB") as stream:
            if cancel:
                with pytest.raises(qe.CancelledError):
                    next(stream)
            else:
                assert pa.RecordBatchReader.from_stream(stream).read_all().to_pydict() == {
                    "c": [12], "sx": [66], "n": [13],
                }
        assert runtime.stats()["spilled_bytes"] == 0
        assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("predicate", ["a = -1", "a < 0"])
def test_distinct_after_nullable_integer_filter(predicate):
    # An unaligned slice includes an empty prefix, a fully selected byte,
    # a mixed byte with nulls, and a partial byte at the end.
    values = [9] * 33 + [-1] * 8 + [9, -1, None, -1, None, 9, -1, -1] + [9, -1, None]
    batch = pa.record_batch({"a": values, "x": list(range(len(values)))}).slice(1)
    with make_runtime() as runtime, qe.Session(runtime) as session:
        session.register("t", batch)
        result = session.sql(f"SELECT count(DISTINCT x) AS n, sum(DISTINCT x) AS s, count(*) AS rows "
                             f"FROM t WHERE {predicate}")
        assert pa.table(result.collect()).to_pydict() == {"n": [13], "s": [523], "rows": [13]}
