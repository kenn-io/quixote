"""Timestamps compared with constants that their unit cannot hold: digits it does not have, and dates it does not reach."""
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe


@pytest.fixture
def ticks():
    """Five ticks around the start of 1970 and a NULL, in each unit."""
    session = qe.Session()
    for unit in ("s", "ms", "us", "ns"):
        table = pa.table({"i": [-2, -1, 0, 1, 2, None], "t": pa.array([-2, -1, 0, 1, 2, None], pa.timestamp(unit))})
        session.register(f"t_{unit}", table)
    return session


def rows(session, table, condition):
    return session.sql(f"SELECT i FROM {table} WHERE {condition} ORDER BY i").collect().to_arrow()["i"].to_pylist()


def test_zones(ticks):
    ticks.register("z", pa.table({"i": [0, 1], "t": pa.array([0, 1], pa.timestamp("ns", "UTC"))}))
    assert rows(ticks, "z", "t < TIMESTAMPTZ '9999-12-31 00:00:00+00'") == [0, 1]
    assert rows(ticks, "z", "t >= TIMESTAMPTZ '1970-01-01 02:00:00+02'") == [0, 1]
    assert rows(ticks, "z", "t > TIMESTAMP '1970-01-01'") == [1]
    assert rows(ticks, "t_ms", "t > TIMESTAMPTZ '1970-01-01 00:00:00.0005+00'") == [1, 2]


def test_row_groups_that_cannot_match_are_not_read(tmp_path, subtests):
    for unit, per_second in [("ms", 10**3), ("us", 10**6), ("ns", 10**9)]:
        with subtests.test(unit=str(unit), per_second=str(per_second)):
            start = 1_700_000_000  # 2023-11-14 22:13:20
            path = tmp_path / "t.parquet"
            times = pa.array([(start + i) * per_second for i in range(40)], pa.timestamp(unit))
            pq.write_table(pa.table({"i": list(range(40)), "t": times}), path, row_group_size=10)
            session = qe.Session()
            session.register("t", path)
            for condition, expected, skipped in (
                ("t < TIMESTAMP '2023-11-14 22:13:25'", 5, 3),
                ("t >= TIMESTAMP '2023-11-14 22:13:54.5'", 5, 3),
                ("t = TIMESTAMP '2023-11-14 22:13:45'", 1, 3),
                ("t BETWEEN TIMESTAMP '2023-11-14 22:13:31' AND TIMESTAMP '2023-11-14 22:13:33.5'", 3, 3),
                ("t IN (TIMESTAMP '2023-11-14 22:13:21', TIMESTAMP '2023-11-14 22:13:59')", 2, 2),
                ("t IN ('2023-11-14 22:13:21', '2023-11-14 22:13:59')", 2, 2),
                ("t < DATE '2023-11-14'", 0, 4),
                ("t < TIMESTAMP '9999-12-31'", 40, 0),
                ("t > TIMESTAMP '9999-12-31'", 0, 4),
            ):
                result = session.sql(f"SELECT i FROM t WHERE {condition}").collect(profile=True)
                scan = next(o for o in result.profile.operators if o["name"] == "ParquetScan")
                assert (result.to_arrow().num_rows, scan["row_groups_pruned"]) == (expected, skipped), condition
