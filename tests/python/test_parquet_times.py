"""Parquet columns with a time of day, in milliseconds, microseconds and nanoseconds."""
import operator
import os
import random

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from parquet_footer import annotate_time

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

TICKS = {"ms": 1_000, "us": 1_000_000, "ns": 1_000_000_000}  # In a second.


def time_type(unit):
    return pa.time32(unit) if unit in ("s", "ms") else pa.time64(unit)


def ticks(column):
    """The numbers that a column of times stores."""
    return column.cast(pa.int32() if pa.types.is_time32(column.type) else pa.int64()).to_pylist()


@pytest.mark.parametrize("page", ["1.0", "2.0"])
@pytest.mark.parametrize("nulls", [False, True])
@pytest.mark.parametrize("encoding", ["dictionary", "PLAIN", "DELTA_BINARY_PACKED", "BYTE_STREAM_SPLIT"])
@pytest.mark.parametrize("unit", TICKS)
def test_encodings(tmp_path, unit, encoding, nulls, page):
    random.seed(7)
    last = 86_400 * TICKS[unit] - 1
    # Few different values in the first half, so that the pages of a dictionary have something to repeat.
    values = [random.choice([0, last, 5, last // 3]) for _ in range(3000)] + [random.randint(0, last) for _ in range(3000)]
    if nulls:
        values = [None if random.random() < 0.2 else value for value in values]
    table = pa.table({"t": pa.array(values, time_type(unit)), "i": range(len(values))})
    options = {"use_dictionary": True} if encoding == "dictionary" else {"use_dictionary": False, "column_encoding": {"t": encoding}}
    path = tmp_path / "t.parquet"
    pq.write_table(table, path, version="2.6", data_page_version=page, data_page_size=4096, row_group_size=2500,
                   write_page_index=True, **options)
    with qe.Session() as session:
        result = session.scan_parquet(path).collect().to_arrow()
        assert result.schema.field("t").type == time_type(unit)
        assert ticks(result["t"]) == values
        session.register("t", path)
        noon = f"TIME{'_NS' if unit == 'ns' else ''} '12:00:00'"
        for text, matches in ((f"t < {noon}", lambda v: v < last // 2 + 1), ("i % 7 = 0 AND t IS NOT NULL", lambda v: True)):
            found = session.sql(f"SELECT i, t FROM t WHERE {text} ORDER BY i").collect().to_arrow()
            expected = [(i, v) for i, v in enumerate(values) if v is not None and matches(v) and ("%" not in text or i % 7 == 0)]
            assert list(zip(found["i"].to_pylist(), ticks(found["t"]))) == expected


@pytest.mark.parametrize("annotation, physical, expected", [
    ({"converted": "ms"}, pa.int32(), pa.time32("ms")),  # Files from before the units had an annotation of their own.
    ({"converted": "us"}, pa.int64(), pa.time64("us")),
    ({"converted": "ms", "unit": "ms"}, pa.int32(), pa.time32("ms")),
    ({"converted": "us", "unit": "us", "utc": False}, pa.int64(), pa.time64("us")),
    ({"unit": "ms", "utc": False}, pa.int32(), pa.time32("ms")),
    ({"unit": "ns"}, pa.int64(), pa.time64("ns")),
    ({"unit": "ns", "utc": False}, pa.int64(), pa.time64("ns")),
    ({"converted": "us", "unit": "ns"}, pa.int64(), None),
    ({"converted": "ms", "unit": "us"}, pa.int64(), None),
    ({"unit": "ms"}, pa.int64(), None),
    ({"unit": "us"}, pa.int32(), None),
    ({"converted": "us"}, pa.int32(), None),
])
def test_annotations(tmp_path, annotation, physical, expected):
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"t": pa.array([5, None, 86_399_999], physical)}), path)
    annotate_time(path, "t", of_day=True, **annotation)
    if expected is None:
        with pytest.raises(NotImplementedError, match="TIME"):
            qe.Session().scan_parquet(path).collect()
    else:
        result = qe.Session().scan_parquet(path).collect().to_arrow()["t"].combine_chunks()
        assert result.equals(pa.array([5, None, 86_399_999], expected))


@pytest.mark.parametrize("unit", TICKS)
def test_inside_nested_values(tmp_path, unit):
    time = time_type(unit)
    table = pa.table({
        "list": pa.array([[1000, None, 3000], None, []], pa.list_(time)),
        "struct": pa.array([{"t": 5000}, {"t": None}, None], pa.struct([("t", time)])),
        "map": pa.array([[("a", 7000)], [], None], pa.map_(pa.string(), time)),
    })
    path = tmp_path / "nested.parquet"
    pq.write_table(table, path)
    result = qe.Session().scan_parquet(path).collect().to_arrow()
    assert [field.type for field in result.schema] == [field.type for field in table.schema]
    assert result.to_pydict() == table.to_pydict()


CONSTANTS = ["TIME '00:00:00'", "TIME '06:00:00'", "TIME '06:00:00.000001'", "TIME '11:59:59.9995'", "TIME_NS '11:59:59.999999999'",
             "'18:00:00'::TIME(0)", "'18:00:00.001'::TIME(3)", "TIME '23:59:59.999999'", "TIME_NS '23:59:59.999999999'"]


def nanoseconds(constant):
    hours, minutes, seconds = constant.split("'")[1].split(":")
    whole, _, digits = seconds.partition(".")
    return (int(hours) * 3600 + int(minutes) * 60 + int(whole)) * 10**9 + int(digits.ljust(9, "0"))


@pytest.mark.parametrize("source", ["arrow", "parquet"])
@pytest.mark.parametrize("unit", ["s", *TICKS])
def test_constants_of_another_unit(tmp_path, unit, source):
    """They are compared as if both had all digits."""
    if source == "parquet" and unit == "s":
        pytest.skip("Parquet has no times in seconds")
    one = 10**9 // TICKS.get(unit, 1)
    values = sorted({n // one + d for n in map(nanoseconds, CONSTANTS) for d in (-1, 0, 1) if 0 <= n // one + d < 86_400 * 10**9 // one})
    table = pa.table({"t": pa.array([*values, None], time_type(unit))})
    with qe.Session() as session:
        path = tmp_path / "t.parquet"
        pq.write_table(table, path, row_group_size=3)
        session.register("t", path if source == "parquet" else table)

        def rows(condition):
            found = session.sql(f"SELECT t FROM t WHERE {condition} ORDER BY t").collect().to_arrow()["t"]
            return ticks(found)

        compare = {"=": operator.eq, "<>": operator.ne, "<": operator.lt, "<=": operator.le, ">": operator.gt, ">=": operator.ge}
        for a in CONSTANTS:
            for name, op in compare.items():
                expected = [v for v in values if op(v * one, nanoseconds(a))]
                assert rows(f"t {name} {a}") == expected, (name, a)
                turned = {"<": ">", ">": "<", "<=": ">=", ">=": "<="}.get(name, name)
                assert rows(f"{a} {turned} t") == expected, (name, a)
            assert rows(f"NOT (t < {a})") == [v for v in values if v * one >= nanoseconds(a)]
        for a, b in ((CONSTANTS[1], CONSTANTS[4]), (CONSTANTS[5], CONSTANTS[2]), (CONSTANTS[3], CONSTANTS[3])):
            low, high = nanoseconds(a), nanoseconds(b)
            assert rows(f"t BETWEEN {a} AND {b}") == [v for v in values if low <= v * one <= high]
            assert rows(f"t NOT BETWEEN {a} AND {b}") == [v for v in values if not low <= v * one <= high]
            assert rows(f"t BETWEEN SYMMETRIC {a} AND {b}") == [v for v in values if min(low, high) <= v * one <= max(low, high)]
        chosen = {nanoseconds(c) for c in CONSTANTS[::2]}
        assert rows(f"t IN ({', '.join(CONSTANTS[::2])})") == [v for v in values if v * one in chosen]
        assert rows(f"t NOT IN ({', '.join(CONSTANTS[::2])})") == [v for v in values if v * one not in chosen]
        assert rows(f"t IN ({CONSTANTS[1]}, NULL)") == [v for v in values if v * one == nanoseconds(CONSTANTS[1])]
        assert rows(f"t NOT IN ({CONSTANTS[1]}, NULL)") == []


@pytest.mark.parametrize("condition, read", [
    ("t = TIME '05:30:00'", 1), ("t < TIME '02:00:00'", 2), ("t >= TIME '22:00:00.000001'", 2), ("t BETWEEN TIME '03:10:00' AND TIME '04:10:00'", 2),
    ("t IN (TIME '01:10:00', TIME_NS '20:10:00')", 2), ("t = TIME_NS '05:30:00.000000001'", 1), ("t < '02:00:00'", 2),
])
@pytest.mark.parametrize("unit", TICKS)
def test_filters_skip_row_groups(tmp_path, unit, condition, read):
    path = tmp_path / "t.parquet"
    # An hour in each row group, a value for each minute.
    pq.write_table(pa.table({"t": pa.array([m * 60 * TICKS[unit] for m in range(24 * 60)], time_type(unit))}), path, row_group_size=60)
    with qe.Session() as session:
        session.register("t", path)
        result = session.sql(f"SELECT count(*) AS n FROM t WHERE {condition}").collect(profile=True)
        scan = next(op for op in result.profile.to_dict()["operators"] if op["name"] == "ParquetScan")
        assert scan["row_groups_total"] - scan["row_groups_pruned"] <= read


def test_files_of_one_table_need_the_same_unit(tmp_path):
    for unit in ("ms", "us"):
        pq.write_table(pa.table({"t": pa.array([0], time_type(unit))}), tmp_path / f"{unit}.parquet")
    with pytest.raises(ValueError, match="incompatible Parquet type"):
        qe.Session().scan_parquet([tmp_path / "ms.parquet", tmp_path / "us.parquet"]).collect()
