"""Hash join probe handoff and duplicate membership across sliced batches."""

import os

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize(("how", "expected"), [
    ("inner", [(1, 10), (1, 12), (4, 10), (4, 12)]),
    ("left", [(1, 10), (1, 12), (2, None), (3, None), (4, 10), (4, 12)]),
    ("right", [(1, 10), (1, 12), (4, 10), (4, 12), (None, 11), (None, 13)]),
    ("full", [(1, 10), (1, 12), (2, None), (3, None), (4, 10), (4, 12),
              (None, 11), (None, 13)]),
    ("semi", [(1,), (4,)]),
    ("anti", [(2,), (3,)]),
    ("right_semi", [(10,), (12,)]),
    ("right_anti", [(11,), (13,)]),
])
def test_probe_handoff_across_batches(workers, how, expected):
    probe = pa.table({"k": ["x", "é", None, "x", "é"], "n": [1, 1, 1, 1, 1],
                      "p": range(5)}).slice(1)
    build = pa.table({"k": ["x", "é", "é", "é", None], "n": [1, 1, 2, 1, 1],
                      "b": range(9, 14)}).slice(1)
    with make_runtime(cpu_threads=workers) as runtime, qe.Session(runtime) as session:
        left = pa.Table.from_batches(probe.to_batches(max_chunksize=1))
        right = pa.Table.from_batches(build.to_batches(max_chunksize=2), schema=build.schema)
        join = session.from_arrow(left).join(session.from_arrow(right), ["k", "n"], how=how)
        columns = [key for key in ("p", "b") if key in join.schema.names]
        result = pa.table(join.select(*columns).stream())
        assert list(zip(*(result[key].to_pylist() for key in columns))) == expected
        # Aggregation permits unordered publication. Every range must reach it once.
        join = session.from_arrow(left).join(session.from_arrow(right), ["k", "n"], how=how)
        assert pa.table(join.select(qe.count_rows()).collect())[0][0].as_py() == len(expected)


@pytest.mark.parametrize("how", ["semi", "anti"])
@pytest.mark.parametrize(("keys", "semi", "anti"), [
    ([], [], [1, 2, 3, 4]),
    ([None, None], [], [1, 2, 3, 4]),
    ([b"", b"a\x00", b"a\x00", None, b"a\x00"], [1, 3], [2, 4]),
])
def test_binary_membership_with_duplicate_build_keys(how, keys, semi, anti):
    probe = pa.table({"k": pa.array([b"a", b"", None, b"a\x00", b"a"], pa.large_binary()),
                      "id": range(5)}).slice(1)
    build = pa.table({"k": pa.array([b"a", *keys], pa.large_binary())}).slice(1)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        right = pa.Table.from_batches(build.to_batches(max_chunksize=2), schema=build.schema)
        join = session.from_arrow(probe).join(session.from_arrow(right), "k", how=how)
        assert pa.table(join.collect())["id"].to_pylist() == (semi if how == "semi" else anti)
        empty = probe.slice(0, 0)
        assert session.from_arrow(right).join(session.from_arrow(empty), "k", how=how).collect().num_rows == (
            0 if how == "semi" else len(keys)
        )
        assert session.from_arrow(empty).join(session.from_arrow(right), "k", how=how).collect().num_rows == 0


def test_membership_residual_needs_later_duplicate():
    probe = pa.table({"k": ["", "a", None, "a"], "x": [2, 3, 4, 5]})
    build = pa.table({"k": ["a", "a", "a", "a", ""], "y": [0, 1, 2, 4, None]})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        residual = qe.col("x") < qe.col("y")
        for how, ids in [("semi", [3]), ("anti", [2, 4, 5])]:
            query = session.from_arrow(probe).join(session.from_arrow(build), "k", how=how, filter=residual)
            assert pa.table(query.collect())["x"].to_pylist() == ids


def test_string_build_budget_failure_releases_buffers():
    build = pa.record_batch({"k": ["skip", "a" * (1 << 19), "ok"]}).slice(1)
    probe = pa.record_batch({"k": ["ok", "skip"]})
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        join = session.from_arrow(probe).join(session.from_arrow(build), "k", how="semi")
        with pytest.raises(qe.ResourceLimitError):
            join.collect(memory_limit="256 KiB")
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0
        assert pa.table(join.collect())["k"].to_pylist() == ["ok"]


def test_cancel_duplicate_probe_keeps_delivered_batch():
    # One tiny input batch per probe row keeps the producer behind the stream.
    probe = pa.table({"k": ["a"] * 12, "id": range(12)})
    build = pa.record_batch({"k": ["a"] * 5, "v": range(5)})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        left = session.from_arrow(pa.Table.from_batches(probe.to_batches(max_chunksize=1)))
        with left.join(session.from_arrow(build), "k").stream(memory_limit="2 MiB") as stream:
            first = next(stream)
            session.cancel()
            with pytest.raises(qe.CancelledError):
                next(stream)
        assert pa.record_batch(first)["v"].to_pylist() == [0, 1, 2, 3, 4]
        assert runtime.stats()["working_live_bytes"] == 0
        assert runtime.stats()["active_reserved_bytes"] == 0


@pytest.mark.parametrize("dtype", [pa.string(), pa.large_string(), pa.binary(), pa.large_binary()])
def test_sliced_nonnull_build_run(dtype):
    keys = pa.array(["prefix", "", "", "ab", "a\x00", "suffix"], type=dtype)
    build = pa.table({"k": keys, "b": range(6)}).slice(1, 4)
    batches = pa.Table.from_batches(build.to_batches(max_chunksize=2))
    probe = pa.record_batch({"k": pa.array(["a\x00", "", "prefix", "suffix"], type=dtype)})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(probe).join(session.from_arrow(batches), "k", how="left")
        result = pa.table(query.collect())
        assert result["b"].to_pylist() == [4, 1, 2, None, None]
        assert result["k_right"].to_pylist() == keys.take([4, 1, 2, None, None]).to_pylist()
        # A contiguous match starts inside both sliced payloads.
        left = session.from_arrow(build.slice(1))
        run = pa.table(left.join(session.from_arrow(build), "b").collect())
        assert run["k"].combine_chunks().equals(keys.slice(2, 3))
        assert run["k_right"].combine_chunks().equals(keys.slice(2, 3))


@pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="requires the optional Parquet component")
@pytest.mark.parametrize("how", ["inner", "semi"])
def test_scan_filter_with_gaps_nulls_and_duplicate_keys(tmp_path, how):
    import pyarrow.parquet as pq

    path = tmp_path / "probe.parquet"
    pq.write_table(pa.table({"k": [None, 5, 0, 1, -1, 4, 5, 2, 3], "p": range(9)}),
                   path, row_group_size=3, use_dictionary=False)
    build = pa.record_batch({"k": [5, None, -1, 5]})
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        query = session.scan_parquet(path).join(session.from_arrow(build), "k", how=how)
        result = pa.table(query.select("p").collect())
        assert result["p"].to_pylist() == ([1, 1, 4, 6, 6] if how == "inner" else [1, 4, 6])
