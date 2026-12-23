"""A join sizes the exact filter for its probe scan by the range of its keys, and gives it up to 1/32 of the memory limit."""
import os
import random

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"), reason="Parquet component not selected")

RANGE, ROWS, PROBES = 9_600_000, 400_000, 160_000
_random = random.Random(8)
# Random keys, so that a filter with less than one bit for each number of the range lets some rows through.
# The exact one takes 1.2 MB. The first and the last number are always there and fix that size.
KEYS = [0, RANGE - 1, *_random.sample(range(1, RANGE - 1), ROWS - 2)]
PROBE_KEYS = _random.sample(range(RANGE), PROBES)
MATCHES = sorted(set(PROBE_KEYS) & set(KEYS))
WITHOUT_PARTNER = PROBES - len(MATCHES)


def join(tmp_path, how, workers, columns, limit, *, spill=False):
    pq.write_table(pa.table({"k": PROBE_KEYS, "u": PROBE_KEYS}), tmp_path / "probe.parquet")
    pq.write_table(pa.table({"key": KEYS, "v": range(ROWS)}), tmp_path / "build.parquet")
    options = {}
    if spill:
        (tmp_path / "spill").mkdir()
        options["spill_directory"] = (tmp_path / "spill").resolve()
    with make_runtime(cpu_threads=workers, **options) as rt, qe.Session(rt) as s:
        joined = s.scan_parquet(tmp_path / "probe.parquet").join(
            s.scan_parquet(tmp_path / "build.parquet"), left_on="k", right_on="key", how=how).select(*columns)
        got = joined.collect(memory_limit=limit, profile=True)
        rejected = sum(op["runtime_filter_rows_pruned"] for op in got.profile.operators)
        assert sorted(pa.table(got)["u"].to_pylist()) == MATCHES
        return rejected, rt.stats()["total_spilled_bytes"]


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("columns", [("u",), ("u", "v")])  # with a column of the build side the join needs its index, too
def test_the_exact_filter_rejects_every_row_without_a_partner(tmp_path, workers, columns):
    # 1/32 of 40 MiB is enough for the 1.2 MB. 1/64 is not, nor is the power of two below 1/32.
    assert join(tmp_path, "inner", workers, columns, "40 MiB")[0] == WITHOUT_PARTNER


@pytest.mark.parametrize("workers", [1, 4])
def test_a_filter_above_its_share_is_not_exact(tmp_path, workers):
    # 1/32 of 36 MiB is less than 1.2 MB. A smaller filter lets some rows through that the join then drops.
    assert 0 < join(tmp_path, "inner", workers, ("u", "v"), "36 MiB")[0] < WITHOUT_PARTNER


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("how", ["inner", "semi"])
def test_a_join_waits_for_an_exact_filter_before_it_spills(tmp_path, how, workers):
    # An index for the build side does not fit beside its rows, but the filter alone settles this join.
    assert join(tmp_path, how, workers, ("u",), "40 MiB", spill=True) == (WITHOUT_PARTNER, 0)
