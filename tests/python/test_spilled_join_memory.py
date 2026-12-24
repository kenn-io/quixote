"""A spilled join leaves room for what the rest of the query holds, and still does not read its files over and over."""
import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime

ROWS = 30_000
LIMIT = "1550 KiB"


def collect(query, limit):
    result = query.collect(memory_limit=limit, profile=True)
    join, = [op for op in result.profile.operators if op["name"] == "HashJoin"]
    assert join["spill_bytes_written"]
    return pa.table(result), join["spill_bytes_read"]


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("how", ["inner", "left", "right"])
def test_a_collected_result_larger_than_half_of_the_limit(tmp_path, how, workers):
    left = pa.table({"k": [i * 7919 % ROWS for i in range(ROWS)], "a": range(ROWS)})
    right = pa.table({"j": [i * 7907 % ROWS for i in range(ROWS)], "b": range(ROWS)})
    with make_runtime(cpu_threads=workers, spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        join = lambda: session.from_arrow(left).join(session.from_arrow(right), left_on="k", right_on="j", how=how)
        # The result takes 938 KiB. The sum holds none of it.
        result, read = collect(join(), LIMIT)
        total, read_for_total = collect(join().select((qe.col("a") + qe.col("b")).sum().alias("s")), LIMIT)
        assert result.nbytes > 750 * 1024
        assert read < 2 * read_for_total
    assert total["s"].to_pylist() == [ROWS * (ROWS - 1)]
    key = dict(zip(right["j"].to_pylist(), right["b"].to_pylist()))
    expected = [(k, a, k, key[k]) for k, a in zip(left["k"].to_pylist(), left["a"].to_pylist())]
    assert sorted(zip(*result.to_pydict().values())) == sorted(expected)


def test_a_result_of_wide_rows_with_one_frequent_key(tmp_path):
    # Half of the build rows have the same key, so no split makes their partition
    # smaller. Their text takes far more than their place in the hash table.
    rows, step = 4000, 100
    text = lambda i: f"{i:04}" + "x" * 1000
    batches = [pa.record_batch({"j": [7 if i % 2 else i for i in range(at, at + step)],
                                "t": [text(i).upper() for i in range(at, at + step)]}) for at in range(0, rows, step)]
    with make_runtime(cpu_threads=1, spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        # The engine owns the text only once an expression has made it.
        build = session.from_arrow(pa.Table.from_batches(batches)).select("j", qe.col("t").lower().alias("t"))
        joined = session.from_arrow(pa.table({"k": range(rows)})).join(build, left_on="k", right_on="j", how="right")
        result, _ = collect(joined, "4900 KiB")
    assert sorted(result["t"].to_pylist()) == [text(i) for i in range(rows)]
    assert result["k"].to_pylist() == result["j"].to_pylist()
