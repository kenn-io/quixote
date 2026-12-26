"""Timestamps in INT96, as Impala, Hive and Spark wrote them: the nanoseconds of a day, and then the number of that day."""
import datetime
import os
import random
import struct

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import quixote as qe
from parquet_footer import data_page, declare_int96, edit_statistics, replace_pages

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="requires the optional Parquet component")

DAY = 86_400 * 10**9
DAY_OF_1970 = 2_440_588
NS = pa.timestamp("ns")


def raw(nanos, day=DAY_OF_1970):
    return struct.pack("<qi", nanos, day)


def bytes_of(value):
    """The INT96 for a number of nanoseconds since 1970."""
    return None if value is None else raw(value % DAY, value // DAY + DAY_OF_1970)


def numbers(column):
    return column.cast(pa.int64()).to_pylist()


def read(path):
    with qe.Session() as session:
        return session.scan_parquet(path).collect().to_arrow()


@pytest.mark.parametrize("page", ["1.0", "2.0"])
@pytest.mark.parametrize("nulls", [False, True])
@pytest.mark.parametrize("dictionary", [False, True])
def test_values(tmp_path, dictionary, nulls, page):
    generator = random.Random(9)
    # Few different values in the first half, so that the pages of a dictionary have something to repeat.
    values = [generator.choice([0, -1, 123_456_789, -DAY]) for _ in range(3000)]
    values += [generator.randrange(-2**63, 2**63) for _ in range(3000)]
    if nulls:
        values = [None if generator.random() < 0.2 else value for value in values]
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"t": pa.array(values, NS), "i": range(len(values))}), path, use_deprecated_int96_timestamps=True,
                   data_page_version=page, data_page_size=4096, row_group_size=2500, use_dictionary=dictionary, write_page_index=True)
    chunk = pq.read_metadata(path).row_group(0).column(0)
    assert chunk.physical_type == "INT96" and chunk.has_dictionary_page == dictionary
    back = read(path)
    assert back.schema.field("t").type == NS and numbers(back["t"]) == values
    assert back["t"].equals(pq.read_table(path)["t"])
    with qe.Session() as session, duckdb.connect() as db:
        session.register("t", path)
        # DuckDB has microseconds.
        early = "SELECT i, CAST(t AS TIMESTAMP) AS t FROM {} WHERE t < TIMESTAMP '1970-01-01' OR i % 7 = 0 ORDER BY i"
        assert session.sql(early.format("t")).to_arrow().to_pylist() == [
            {"i": i, "t": t} for i, t in db.execute(early.format(f"'{path}'")).fetchall()]
        for text, matches in (("t = TIMESTAMP_NS '1970-01-01 00:00:00.123456789'", lambda v: v == 123_456_789),
                              ("t >= TIMESTAMP_NS '2200-06-01'", lambda v: v >= 7_270_992_000 * 10**9),
                              ("i % 501 = 0 AND t IS NOT NULL", lambda v: True)):
            got = session.sql(f"SELECT i, t FROM t WHERE {text} ORDER BY i").to_arrow()
            want = [(i, v) for i, v in enumerate(values) if v is not None and matches(v) and ("%" not in text or i % 501 == 0)]
            assert want and list(zip(got["i"].to_pylist(), numbers(got["t"]))) == want
        got = session.sql("SELECT t, count(*) AS n FROM t GROUP BY t ORDER BY n DESC, t LIMIT 1").to_arrow()
        most = max(set(values), key=lambda v: (values.count(v), v is not None and -v))
        assert numbers(got["t"]) == [most] and got["n"].to_pylist() == [values.count(most)]


def write_raw(path, **columns):
    pq.write_table(pa.table({name: pa.array(values, kind) for name, (values, kind) in columns.items()}), path, use_dictionary=False)
    declare_int96(path)


def test_the_ends_of_the_range(tmp_path):
    path = tmp_path / "t.parquet"
    ends = [-2**63, -2**63 + 1, 2**63 - 1]
    write_raw(path, t=([bytes_of(value) for value in ends], pa.binary(12)))
    assert numbers(read(path)["t"]) == ends
    # Sentinels such as these are common. They do not become other dates.
    first, last = datetime.date(1, 1, 1), datetime.date(9999, 12, 31)
    days = [(day - datetime.date(1970, 1, 1)).days * DAY for day in (first, last)]
    for value in (-2**63 - 1, 2**63, *days):
        write_raw(path, t=([bytes_of(0), None, bytes_of(value)], pa.binary(12)), i=([1, 2, 3], pa.int64()))
        with qe.Session() as session:
            session.register("t", path)
            with pytest.raises(ValueError, match=r'"t" has an INT96 timestamp outside of the range of its type timestamp\(ns\), in file ".*t.parquet"'):
                session.sql("SELECT max(t) AS t FROM t").to_arrow()
            assert session.sql("SELECT sum(i) AS n FROM t").to_arrow()["n"].to_pylist() == [6]


def test_a_time_outside_of_its_day_counts_on(tmp_path):
    """Some old writers did not normalize them."""
    path = tmp_path / "t.parquet"
    write_raw(path, t=([raw(-1), raw(DAY + 5), raw(-DAY * 3, DAY_OF_1970 + 3), raw(2**63 - 1)], pa.binary(12)))
    assert numbers(read(path)["t"]) == [-1, DAY + 5, 0, 2**63 - 1]


def test_inside_nested_values(tmp_path):
    items = pa.array([bytes_of(value) for value in (1, None, -3, 4)], pa.binary(12))
    table = pa.table({
        "list": pa.ListArray.from_arrays([0, 3, 3, 4], items),
        "struct": pa.StructArray.from_arrays([items.slice(1), pa.array(["a", None, "c"])], ["t", "s"]),
        "map": pa.MapArray.from_arrays([0, 1, 1, 4], pa.array(["w", "x", "y", "z"]), items),
    })
    path = tmp_path / "t.parquet"
    for dictionary in (False, True):
        pq.write_table(table, path, use_dictionary=dictionary)
        declare_int96(path)
        back = read(path)
        assert numbers(back["list"].combine_chunks().flatten()) == [1, None, -3, 4]
        assert back["list"].combine_chunks().offsets.to_pylist() == [0, 3, 3, 4]
        assert numbers(back["struct"].combine_chunks().field("t")) == [None, -3, 4]
        assert numbers(back["map"].combine_chunks().items) == [1, None, -3, 4]


def test_statistics_are_not_used(tmp_path):
    """Writers ordered INT96 in different ways, so their smallest and largest value can be any."""
    path = tmp_path / "t.parquet"
    values = [10 * DAY + 1, 5 * DAY + 7, None, 9 * DAY]
    table = pa.table({"t": pa.array([bytes_of(value) for value in values], pa.binary(12))})
    pq.write_table(table, path, use_dictionary=False, write_page_index=True)
    declare_int96(path)
    wrong = bytes_of(6 * DAY)
    edit_statistics(path, "t", lambda statistics, group: statistics.update({1: wrong, 2: wrong, 5: wrong, 6: wrong}))
    with qe.Session() as session:
        session.register("t", path)
        got = session.sql("SELECT min(t) AS low, max(t) AS high, count(t) AS n FROM t").to_arrow()
        assert (*numbers(got["low"]), *numbers(got["high"]), *got["n"].to_pylist()) == (5 * DAY + 7, 10 * DAY + 1, 3)
        for text, n in (("t > TIMESTAMP '1970-01-08'", 2), ("t < TIMESTAMP '1970-01-07'", 1), ("t = TIMESTAMP '1970-01-10'", 1), ("t IS NULL", 1)):
            assert session.sql(f"SELECT count(*) AS n FROM t WHERE {text}").to_arrow()["n"].to_pylist() == [n]


@pytest.mark.parametrize("encoding, values, error", [
    (0, raw(5) + raw(6)[:11], "truncated Parquet PLAIN values"),
    (5, b"\x80\x01\x04\x02\x02\x02\x00\x00\x00\x00\x00", "delta encoding requires integer storage"),
])
def test_damaged_pages(tmp_path, encoding, values, error):
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"t": pa.array([5, 6], NS)}), path, use_deprecated_int96_timestamps=True)
    replace_pages(path, [[data_page([], [1, 1], values, 0, 1, encoding=encoding)]])
    with pytest.raises(ValueError, match=error):
        read(path)
