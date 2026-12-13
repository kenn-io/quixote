"""Hash joins on sliced string and binary keys, including spill replay."""

from collections import Counter

import pyarrow as pa
import pytest

import quixote as qe
from runtime_factory import make_runtime


def batches(keys, dtype, name, size):
    column = pa.array([b"prefix", *keys, b"suffix"], type=dtype)
    table = pa.table({name: range(len(column)), "k": column}).slice(1, len(keys))
    return pa.Table.from_batches(table.to_batches(max_chunksize=size), schema=table.schema)


@pytest.mark.parametrize("dtype", [pa.string(), pa.large_string(), pa.binary(), pa.large_binary()])
@pytest.mark.parametrize(("how", "expected"), [
    ("inner", [(1, 1), (1, 4), (1, 5), (3, 2)]),
    ("left", [(1, 1), (1, 4), (1, 5), (2, None), (3, 2), (4, None)]),
    ("right", [(1, 1), (1, 4), (1, 5), (3, 2), (None, 3), (None, 6)]),
    ("full", [(1, 1), (1, 4), (1, 5), (2, None), (3, 2), (4, None), (None, 3), (None, 6)]),
    ("semi", [(1,), (3,)]),
    ("anti", [(2,), (4,)]),
    ("right_semi", [(1,), (2,), (4,), (5,)]),
    ("right_anti", [(3,), (6,)]),
])
def test_duplicate_after_unique_string_batches(dtype, how, expected):
    probe = batches([b"a\0", None, b"", b"prefix"], dtype, "p", 3)
    build = batches([b"a\0", b"", None, b"a\0", b"a\0", b"a"], dtype, "b", 2)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(probe).join(session.from_arrow(build), "k", how=how)
        columns = [name for name in ("p", "b") if name in query.schema.names]
        result = pa.table(query.select(*columns).stream())
        assert list(zip(*(result[name].to_pylist() for name in columns))) == expected
        assert runtime.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("size", [1, 10])
def test_unique_binary_probe_scalar_and_vector_tail(size):
    # Single rows use the scalar lookup. Ten rows include an AVX2 group and a tail.
    keys = [b"", b"\xff", b"\0", b"a", b"ab", b"c", b"d", b"e", b"f", b"g"]
    build = batches(keys, pa.large_binary(), "b", size)
    probe = batches([*keys[:6], None, keys[7], b"z", keys[9]], pa.large_binary(), "p", size)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        query = session.from_arrow(probe).join(session.from_arrow(build), "k", how="left")
        assert pa.table(query.collect())["b"].to_pylist() == [1, 2, 3, 4, 5, 6, None, 8, None, 10]
        assert runtime.stats()["working_live_bytes"] == 0


@pytest.mark.parametrize("how", ["semi", "anti"])
def test_first_qualifying_duplicate_in_later_batch(how):
    probe = batches([b"", b"y", None], pa.large_binary(), "p", 2)
    build = batches([b"", b"y", b"", b"", b""], pa.large_binary(), "b", 1)
    with make_runtime(cpu_threads=4) as runtime, qe.Session(runtime) as session:
        left = session.from_arrow(probe)
        right = session.from_arrow(build)
        query = left.join(right, "k", how=how, filter=qe.col("b") > 3)
        assert pa.table(query.collect())["p"].to_pylist() == ([1] if how == "semi" else [2, 3])
        empty_build = session.from_arrow(probe).join(session.from_arrow(build.slice(0, 0)), "k", how=how)
        assert empty_build.collect().num_rows == (0 if how == "semi" else 3)
        empty_probe = session.from_arrow(probe.slice(0, 0)).join(session.from_arrow(build), "k", how=how)
        assert empty_probe.collect().num_rows == 0
        assert runtime.stats()["working_live_bytes"] == 0


def test_staged_composite_join_matches_both_keys_across_batches(tmp_path):
    build = pa.table({"s": ["a", "a", "b", "a", "a", "b"], "n": [2, 2, 3, 1, 2, 3], "v": range(6)})
    probe = pa.table({"s": ["b", "a"], "n": [3, 2]})
    with make_runtime(cpu_threads=2, spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        right = session.from_arrow(pa.Table.from_batches(build.to_batches(max_chunksize=2)))
        result = session.from_arrow(probe).join(right, ["s", "n"]).collect()
        assert pa.table(result)["v"].to_pylist() == [2, 5, 0, 1, 4]
        stats = runtime.stats()
        assert stats["total_spilled_bytes"] == stats["working_live_bytes"] == 0


@pytest.mark.parametrize("how", ["inner", "left", "right", "full", "semi", "anti", "right_semi", "right_anti"])
def test_spilled_join_with_nullable_payloads_and_residual(tmp_path, how):
    keys = [bytes([i]) * 4096 for i in range(160)]
    build = pa.table({
        "k": [*keys, keys[3]],
        "b": pa.array([*range(160), None], pa.int32()),
        "v": pa.array([*range(160), 160], pa.int16()),
    }).slice(1)
    probe = pa.table({"k": [keys[3], keys[159], keys[0], None], "p": [1, 2, 3, 4]})
    with make_runtime(cpu_threads=2, spill_directory=tmp_path) as runtime, qe.Session(runtime) as session:
        right = session.from_arrow(pa.Table.from_batches(build.to_batches(max_chunksize=6)))
        query = session.from_arrow(probe).join(right, "k", how=how, filter=qe.col("v") > 3)
        columns = [name for name in ("p", "b", "v") if name in query.schema.names]
        table = pa.table(query.select(*columns).stream(memory_limit="1 MiB"))
        rows = zip(*(table[name].to_pylist() for name in columns))
        if how in ("semi", "anti"):
            expected = [(1,), (2,)] if how == "semi" else [(3,), (4,)]
        elif how in ("right_semi", "right_anti"):
            expected = [(159, 159), (None, 160)] if how == "right_semi" else [(i, i) for i in range(1, 159)]
        else:
            expected = [(1, None, 160), (2, 159, 159)]
            if how in ("left", "full"):
                expected.extend([(3, None, None), (4, None, None)])
            if how in ("right", "full"):
                expected.extend((None, i, i) for i in range(1, 159))
        assert Counter(rows) == Counter(expected)
        stats = runtime.stats()
        assert stats["total_spilled_bytes"] > 0
        assert stats["working_live_bytes"] == stats["active_reserved_bytes"] == stats["spilled_bytes"] == 0
        assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("quota", ["4 KiB", "8 MiB"])
def test_spilled_binary_duplicates_and_quota_failure(tmp_path, quota):
    keys = [bytes([i]) * 16384 for i in range(40)]
    build = batches([*keys, keys[3], None, keys[3]], pa.binary(), "b", 5)
    probe = batches([keys[3], keys[-1], None], pa.binary(), "p", 2)
    with (
        make_runtime(cpu_threads=2, spill_directory=tmp_path, max_spill_bytes=quota) as runtime,
        qe.Session(runtime) as session,
    ):
        query = session.from_arrow(probe).join(session.from_arrow(build), "k").select("b")
        if quota == "4 KiB":
            with pytest.raises(qe.ResourceLimitError, match="spill"):
                query.collect(memory_limit="1 MiB")
        else:
            result = pa.table(query.stream(memory_limit="1 MiB"))
            assert sorted(result["b"].to_pylist()) == [4, 40, 41, 43]
            assert runtime.stats()["total_spilled_bytes"] > 0
        stats = runtime.stats()
        assert stats["working_live_bytes"] == stats["active_reserved_bytes"] == stats["spilled_bytes"] == 0
        assert not list(tmp_path.iterdir())
