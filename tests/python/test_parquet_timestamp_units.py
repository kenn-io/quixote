"""Parquet timestamps in milliseconds, microseconds and nanoseconds."""
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from parquet_footer import annotate_time

VALUES = {"ms": [-1, 0, None, 1_790_000_000_123], "us": [-1, 0, None, 1_790_000_000_123_456], "ns": [-1, 0, None, 1_790_000_000_123_456_789]}


@pytest.mark.parametrize("dictionary", [False, True])
@pytest.mark.parametrize("zone", [None, "UTC"])
@pytest.mark.parametrize("unit", VALUES)
def test_units(tmp_path, unit, zone, dictionary):
    table = pa.table({"t": pa.array(VALUES[unit], pa.timestamp(unit, zone)), "i": [0, 1, 2, 3]})
    path = tmp_path / "t.parquet"
    pq.write_table(table, path, version="2.6", row_group_size=2, use_dictionary=dictionary)
    session = qe.Session()
    result = session.scan_parquet(path).collect().to_arrow()
    assert result.schema.field("t").type == table.schema.field("t").type
    assert result["t"].cast(pa.int64()).to_pylist() == VALUES[unit]
    session.register("t", path)
    text = "TIMESTAMPTZ '2026-01-01 00:00:00+00'" if zone else "TIMESTAMP '2026-01-01'"
    assert session.sql(f"SELECT i FROM t WHERE t > {text}").collect().to_arrow()["i"].to_pylist() == [3]
    assert session.sql(f"SELECT i FROM t WHERE t < {text} ORDER BY i").collect().to_arrow()["i"].to_pylist() == [0, 1]


@pytest.mark.parametrize("annotation, expected", [
    ({"converted": "ms"}, pa.timestamp("ms", "UTC")),  # Files from before the units had an annotation of their own.
    ({"converted": "us"}, pa.timestamp("us", "UTC")),
    ({"converted": "ms", "unit": "ms"}, pa.timestamp("ms", "UTC")),
    ({"converted": "ms", "unit": "ms", "utc": False}, pa.timestamp("ms")),
    ({"unit": "ns", "utc": False}, pa.timestamp("ns")),
    ({"converted": "us", "unit": "ms"}, None),
    ({"converted": "ms", "unit": "ns"}, None),
])
def test_annotations(tmp_path, annotation, expected):
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"t": pa.array([-1, 5], pa.int64())}), path)
    annotate_time(path, "t", **annotation)
    if expected is None:
        with pytest.raises(NotImplementedError, match="unsupported Parquet TIMESTAMP annotation"):
            qe.Session().scan_parquet(path).collect()
    else:
        assert qe.Session().scan_parquet(path).collect().to_arrow()["t"].combine_chunks().equals(pa.array([-1, 5], expected))


@pytest.mark.parametrize("unit", VALUES)
def test_inside_nested_values(tmp_path, unit):
    time = pa.timestamp(unit)
    table = pa.table({
        "list": pa.array([[1000, None, 3000], None, []], pa.list_(time)),
        "struct": pa.array([{"t": 5000}, {"t": None}, None], pa.struct([("t", time)])),
        "map": pa.array([[("a", 7000)], [], None], pa.map_(pa.string(), time)),
    })
    path = tmp_path / "nested.parquet"
    pq.write_table(table, path)
    session = qe.Session()
    result = session.scan_parquet(path).collect().to_arrow()
    assert [field.type for field in result.schema] == [field.type for field in table.schema]
    assert result.to_pydict() == table.to_pydict()
    if unit != "us":
        with pytest.raises(NotImplementedError, match="Parquet output does not support"):
            session.scan_parquet(path).select("list").write_parquet(tmp_path / "out.parquet")


def test_files_of_one_table_need_the_same_unit(tmp_path):
    for unit in ("ms", "ns"):
        pq.write_table(pa.table({"t": pa.array([0], pa.timestamp(unit))}), tmp_path / f"{unit}.parquet")
    with pytest.raises(ValueError, match="incompatible Parquet type"):
        qe.Session().scan_parquet([tmp_path / "ms.parquet", tmp_path / "ns.parquet"]).collect()


def test_only_microseconds_are_written(tmp_path):
    session = qe.Session()
    session.register("t", pa.table({"t": pa.array([1_500], pa.timestamp("ns"))}))
    path = tmp_path / "out.parquet"
    with pytest.raises(NotImplementedError, match=r"Parquet output does not support timestamp\(ns\) \(column t\)"):
        session.sql("SELECT t FROM t").write_parquet(path)
    session.sql("SELECT CAST(t AS TIMESTAMP) AS t FROM t").write_parquet(path)
    assert session.scan_parquet(path).collect().to_arrow()["t"].cast(pa.int64()).to_pylist() == [1]
