# SPDX-License-Identifier: MIT
"""When a grouping in one context goes to disk, and what its memory limit still guarantees."""
import pyarrow as pa
import pytest
import quixote as qe

MIB = 1 << 20
LIMIT = 64 * MIB


@pytest.fixture
def runtime(tmp_path):
    path = tmp_path.resolve() / "spill"
    path.mkdir()
    with qe.Runtime(cpu_threads=1, io_threads=1, spill_directory=path) as runtime:
        yield runtime
        stats = runtime.stats()
        assert stats["peak_working_bytes"] <= LIMIT
        assert stats["working_live_bytes"] == stats["active_reserved_bytes"] == stats["spilled_bytes"] == 0
    assert list(path.iterdir()) == []


def long_keys(mib, *extra):
    """Batches of 64 KiB keys that take `mib` MiB, then `extra` keys, then the first half of the keys again."""
    keys = [f"{i:06d}" + "x" * (65_000 - 6) for i in range(mib * 16)]
    keys = [*keys, *extra, *keys[:len(keys) // 2]]
    counts = {}
    for key in keys:
        counts[key] = counts.get(key, 0) + 1
    return pa.Table.from_batches([pa.record_batch({"k": keys[i:i + 16]}) for i in range(0, len(keys), 16)]), counts


def counted(session, table):
    return session.from_arrow(table).group_by("k").agg(qe.count_rows().alias("n"))


def read(stream):
    counts = {}
    for batch in stream:
        rows = pa.record_batch(batch)
        counts.update(zip(rows["k"].to_pylist(), rows["n"].to_pylist()))
        del rows, batch
    return counts


def test_long_keys_that_fit_stay_in_memory(runtime):
    # Text never moves once it is stored, so a table that is mostly text needs
    # no room for a second copy. These keys take 40% of the limit.
    table, expected = long_keys(26)
    with qe.Session(runtime, query_memory_limit=LIMIT) as session:
        with counted(session, table).stream(max_contexts=1) as stream:
            assert read(stream) == expected
    assert runtime.stats()["total_spilled_bytes"] == 0


def test_arrays_that_cannot_double_go_to_disk(runtime):
    # Groups without text sit in arrays that are copied when they are full. At
    # 262,144 groups these hold more than a third of the limit.
    rows = 270_000
    table = pa.table({"k": pa.array(range(rows), pa.int64())})
    sums = [(qe.col("k") + i).sum().alias(f"s{i}") for i in range(8)]
    with qe.Session(runtime, query_memory_limit=LIMIT) as session:
        with session.from_arrow(table).group_by("k").agg(*sums).stream(max_contexts=1) as stream:
            found = sum(sum(pa.record_batch(batch)["s7"].to_pylist()) for batch in stream)
    assert found == sum(range(rows)) + 7 * rows
    assert runtime.stats()["total_spilled_bytes"] > 0


def test_keys_that_do_not_fit_go_to_disk(runtime):
    table, expected = long_keys(90)
    with qe.Session(runtime, query_memory_limit=LIMIT) as session:
        with counted(session, table).stream(max_contexts=1) as stream:
            assert read(stream) == expected
        assert runtime.stats()["total_spilled_bytes"] > 0
        # The collected result has all of the keys, which the limit does not allow.
        with pytest.raises(qe.ResourceLimitError):
            counted(session, long_keys(90)[0]).collect(max_contexts=1)


@pytest.mark.parametrize("consumer", ["collect", "sort", "top"])
def test_result_beside_a_large_table(runtime, consumer):
    # The table fits, and so does the result, but not both at once.
    table, expected = long_keys(38)
    with qe.Session(runtime, query_memory_limit=LIMIT) as session:
        groups = counted(session, table)
        if consumer == "collect":
            rows = pa.table(groups.collect(max_contexts=1))
            assert dict(zip(rows["k"].to_pylist(), rows["n"].to_pylist())) == expected
            del rows
        else:
            ordered = groups.sort("k", descending=True)
            with (ordered if consumer == "sort" else ordered.limit(5)).stream(max_contexts=1) as stream:
                found = read(stream)
            keys = sorted(expected, reverse=True)
            assert list(found.items()) == [(k, expected[k]) for k in (keys if consumer == "sort" else keys[:5])]


def test_oversized_key_after_a_large_table(runtime):
    # Writing a group to disk takes a few copies of its key. A key that is this
    # long must not meet a table that leaves no room for them.
    big = "y" * (12 * MIB)
    table, expected = long_keys(41, big)
    with qe.Session(runtime, query_memory_limit=LIMIT) as session:
        with counted(session, table).stream(max_contexts=1) as stream:
            assert read(stream) == expected


def test_a_key_larger_than_the_limit_is_an_error(runtime):
    table, _ = long_keys(26, "z" * (LIMIT + 1))
    with qe.Session(runtime, query_memory_limit=LIMIT) as session:
        with pytest.raises(qe.ResourceLimitError):
            with counted(session, table).stream(max_contexts=1) as stream:
                read(stream)
