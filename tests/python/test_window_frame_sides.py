"""Frames that end at the current row, or begin after it, also among rows with equal order keys."""
import random

import pyarrow as pa
import pytest

import quixote as qe


@pytest.mark.parametrize("partition", ["k", None])
@pytest.mark.parametrize("seed", range(4))
def test_a_frame_can_stop_at_the_current_row(seed, partition):
    pick = random.Random(seed)
    rows = [(pick.randrange(3), pick.randrange(12), pick.choice([None, *range(9)]), i) for i in range(120)]
    table = pa.record_batch({name: [row[i] for row in rows] for i, name in enumerate("ktvi")})
    query = qe.Session().from_arrow(table)
    for name, frame in {"before": qe.range_between(-3, 0, exclude="following"), "after": qe.range_between(0, 3, exclude="preceding")}.items():
        query = query.window(qe.col("v").sum().alias(name), qe.count_rows().alias(name + "_rows"), qe.col("i").min().alias(name + "_first"),
                             partition_by=partition, order_by="t", frame=frame)
    for row in query.collect().to_arrow().to_pylist():
        same = [r for r in rows if partition is None or r[0] == row["k"]]
        place = (row["t"], row["i"])  # Rows with equal keys stand in the order of the input.
        before = [r for r in same if r[1] >= row["t"] - 3 and (r[1], r[3]) <= place]
        after = [r for r in same if r[1] <= row["t"] + 3 and (r[1], r[3]) > place]
        for name, frame in (("before", before), ("after", after)):
            values = [r[2] for r in frame if r[2] is not None]
            assert row[name + "_rows"] == len(frame)
            assert row[name] == (sum(values) if values else None)
            assert row[name + "_first"] == min((r[3] for r in frame), default=None)
