"""With a spill directory, a join that a bitmap in the probe scan settles does not write its build side to disk."""
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component not selected")

ROWS = 400_000


def run(tmp_path, keys, how, workers, *, key_type=pa.int64(), shift=0, columns=("u",), borrowed=False, limit="32 MiB"):
    """Join every tenth number up to two million, and one null, to a build side with these keys."""
    probe, build = tmp_path / "probe.parquet", tmp_path / "build.parquet"
    numbers = pa.array([None, *(k + shift for k in range(0, 2_000_000, 10))], key_type)
    pq.write_table(pa.table({"k": numbers, "u": range(-1, 200_000)}), probe, row_group_size=50_000)
    table = pa.table({"key": pa.array([None if k is None else k + shift for k in keys], key_type),
                      "v": range(len(keys))})
    pq.write_table(table, build, row_group_size=50_000)
    (tmp_path / "spill").mkdir()
    with make_runtime(cpu_threads=workers, spill_directory=(tmp_path / "spill").resolve()) as rt, qe.Session(rt) as s:
        right = s.from_arrow(table) if borrowed else s.scan_parquet(build)
        joined = s.scan_parquet(probe).join(right, left_on="k", right_on="key", how=how).select(*columns)
        rows = sorted(pa.table(joined.collect(memory_limit=limit))["u"].to_pylist())
        stats = rt.stats()
        assert stats["spilled_bytes"] == stats["working_live_bytes"] == 0
        return rows, stats["total_spilled_bytes"]


def matches(keys):
    """The value of `u` for each build row that has a partner."""
    return sorted(k // 10 for k in keys if k is not None and k % 10 == 0 and k < 2_000_000)


# Every fourth number, in no order. An index for them would not fit, a bitmap over their range does.
KEYS = [i * 7919 % ROWS * 4 for i in range(ROWS)]


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("how", ["inner", "semi"])
@pytest.mark.parametrize(("key_type", "shift", "nulls"), [
    (pa.int64(), 0, False), (pa.int64(), -(2**63), True), (pa.int32(), -1_000_000, True)])
def test_a_bitmap_settles_the_join_without_a_spill(tmp_path, how, workers, key_type, shift, nulls):
    keys = [None if nulls and i % 1000 == 7 else k for i, k in enumerate(KEYS)]
    assert run(tmp_path, keys, how, workers, key_type=key_type, shift=shift) == (matches(keys), 0)


@pytest.mark.parametrize("workers", [1, 4])
def test_repeated_keys_settle_a_semi_join_only(tmp_path, workers):
    # The last row repeats a key that has a partner. An inner join returns that partner twice,
    # which a bitmap cannot do.
    keys = [*KEYS, 40]
    (tmp_path / "semi").mkdir()
    assert run(tmp_path / "semi", keys, "semi", workers) == (matches(KEYS), 0)
    rows, spilled = run(tmp_path, keys, "inner", workers)
    assert rows == matches(keys) and rows.count(4) == 2
    assert spilled > 0


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("how", ["inner", "semi"])
@pytest.mark.parametrize("position", [0, ROWS // 2, ROWS])
def test_keys_too_far_apart_are_spilled(tmp_path, how, workers, position):
    # One key far outside makes the bitmap larger than its share of the limit. The join
    # can learn that from its first rows, or only after it has kept all the others.
    keys = [*KEYS[:position], 10**12, *KEYS[position:]]
    rows, spilled = run(tmp_path, keys, how, workers)
    assert rows == matches(keys)
    assert spilled > 0


def test_little_memory_for_each_thread_spills(tmp_path):
    # The bitmap would fit here too. But the scan goes on beside the operators after the join, and
    # with so little memory a sort among them would no longer have enough.
    (tmp_path / "few").mkdir()
    assert run(tmp_path / "few", KEYS, "semi", 8) == (matches(KEYS), 0)
    rows, spilled = run(tmp_path, KEYS, "semi", 9)
    assert rows == matches(KEYS)
    assert spilled > 0


@pytest.mark.parametrize(("how", "options"), [
    ("left", {}), ("anti", {}),
    ("inner", {"columns": ("u", "v")}),  # the output has a build column
    ("semi", {"borrowed": True}),  # Arrow memory is not charged to the query
    ("semi", {"limit": "20 MiB"}),  # the keys alone are more than an eighth of the limit
])
def test_other_joins_spill_as_before(tmp_path, how, options):
    rows, spilled = run(tmp_path, KEYS, how, 4, **options)
    everyone, found = list(range(-1, 200_000)), matches(KEYS)
    assert rows == {"left": everyone, "anti": sorted(set(everyone) - set(found))}.get(how, found)
    assert spilled > 0
