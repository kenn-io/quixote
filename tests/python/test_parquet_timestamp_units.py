"""Parquet timestamps in milliseconds, microseconds and nanoseconds."""
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe

VALUES = {"ms": [-1, 0, None, 1_790_000_000_123], "us": [-1, 0, None, 1_790_000_000_123_456], "ns": [-1, 0, None, 1_790_000_000_123_456_789]}


@pytest.mark.parametrize("zone", [None, "UTC"])
@pytest.mark.parametrize("unit", VALUES)
def test_units(tmp_path, unit, zone):
    table = pa.table({"t": pa.array(VALUES[unit], pa.timestamp(unit, zone)), "i": [0, 1, 2, 3]})
    path = tmp_path / "t.parquet"
    pq.write_table(table, path, version="2.6", row_group_size=2)
    session = qe.Session()
    result = session.scan_parquet(path).collect().to_arrow()
    assert result.schema.field("t").type == table.schema.field("t").type
    assert result["t"].cast(pa.int64()).to_pylist() == VALUES[unit]
    # The statistics of the row groups are in the unit of the file.
    late = datetime(2026, 1, 1, tzinfo=timezone.utc if zone else None)
    if unit == "us":
        assert session.scan_parquet(path).filter(qe.col("t") > late).select("i").collect().to_arrow()["i"].to_pylist() == [3]
    session.register("t", path)
    text = "TIMESTAMPTZ '2026-01-01 00:00:00+00'" if zone else "TIMESTAMP '2026-01-01'"
    assert session.sql(f"SELECT i FROM t WHERE t > {text}").collect().to_arrow()["i"].to_pylist() == [3]
    assert session.sql(f"SELECT i FROM t WHERE t < {text} ORDER BY i").collect().to_arrow()["i"].to_pylist() == [0, 1]
