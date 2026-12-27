"""Distances that are finer than the unit of the time column, in as-of joins and RANGE frames."""
import pyarrow as pa
import pytest

import quixote as qe

COLUMNS = {"s": (pa.timestamp("s", "UTC"), (1500, "millisecond")), "ms": (pa.timestamp("ms", "UTC"), (1500, "microsecond")), "date": (pa.date32(), (36, "hour"))}


def test_one_and_a_half_units_reach_one_unit(subtests):
    for kind in COLUMNS:
        with subtests.test(kind=str(kind)):
            unit, distance = COLUMNS[kind]
            session = qe.Session()

            def times(*values):
                return pa.array(values, pa.int32() if kind == "date" else pa.int64()).cast(unit)
            left, right = pa.table({"t": times(10, 11, 12, 13)}), pa.table({"t": times(10), "x": [1]})
            for direction, found in (("backward", [1, 1, None, None]), ("forward", [1, None, None, None])):
                query = session.from_arrow(left).asof_join(session.from_arrow(right), "t", within=distance, direction=direction)
                assert query.collect().to_arrow()["x"].to_pylist() == found
            frame = qe.range_between((-distance[0], distance[1]), distance)
            counted = session.from_arrow(left).window(qe.count_rows().alias("n"), order_by="t", frame=frame).sort("t")
            assert counted.collect().to_arrow()["n"].to_pylist() == [2, 3, 3, 2]
