"""Timestamps in INT96, as Impala, Hive and Spark wrote them: the nanoseconds of a day, and then the number of that day."""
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
US = pa.timestamp("us")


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


def duckdb_rows(query, path):
    with duckdb.connect() as db:
        return db.execute(query.format(f"'{path}'")).fetchall()


@pytest.mark.parametrize("page", ["1.0", "2.0"])
@pytest.mark.parametrize("nulls", [False, True])
@pytest.mark.parametrize("dictionary", [False, True])
def test_values(tmp_path, dictionary, nulls, page):
    generator = random.Random(9)
    # Few different values in the first half, so that the pages of a dictionary have something to repeat.
    nanos = [generator.choice([0, -1, 123_456_789, -DAY]) for _ in range(3000)]
    nanos += [generator.randrange(-2**63, 2**63) for _ in range(3000)]
    if nulls:
        nanos = [None if generator.random() < 0.2 else value for value in nanos]
    # Further digits are cut off, and those of a time before 1970 too.
    values = [value and value // 1000 for value in nanos]
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"t": pa.array(nanos, pa.timestamp("ns")), "i": range(len(nanos))}), path, use_deprecated_int96_timestamps=True,
                   data_page_version=page, data_page_size=4096, row_group_size=2500, use_dictionary=dictionary, write_page_index=True)
    chunk = pq.read_metadata(path).row_group(0).column(0)
    assert chunk.physical_type == "INT96" and chunk.has_dictionary_page == dictionary
    back = read(path)
    assert back.schema.field("t").type == US and numbers(back["t"]) == values
    assert back["t"].equals(pq.read_table(path, coerce_int96_timestamp_unit="us")["t"])
    with qe.Session() as session:
        session.register("t", path)
        early = "SELECT i, t FROM {} WHERE t < TIMESTAMP '1970-01-01' OR i % 7 = 0 ORDER BY i"
        assert session.sql(early.format("t")).to_arrow().to_pylist() == [{"i": i, "t": t} for i, t in duckdb_rows(early, path)]
        for text, matches in (("t = TIMESTAMP '1970-01-01 00:00:00.123456'", lambda v: v == 123_456),
                              ("t >= TIMESTAMP '2200-06-01'", lambda v: v >= 7_270_992_000 * 10**6),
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


@pytest.mark.parametrize("dictionary", [False, True])
def test_dates_far_away(tmp_path, dictionary):
    """Files use the first and the last year for no beginning and no end. Nanoseconds in 64 bits have neither."""
    days = {1_721_426: "0001-01-01", 2_299_160: "1582-10-14", 2_299_161: "1582-10-15",  # When the calendar changed. Here it did not.
            2_333_836: "1677-09-21", 2_333_837: "1677-09-22", 2_547_339: "2262-04-11", 2_547_340: "2262-04-12", 5_373_484: "9999-12-31"}
    path = tmp_path / "t.parquet"
    values = [raw(nanos, day) for day in days for nanos in (0, DAY - 1)]
    pq.write_table(pa.table({"t": pa.array(values, pa.binary(12))}), path, use_dictionary=dictionary)
    declare_int96(path)
    texts = [(f"{day} {time}",) for day in days.values() for time in ("00:00:00", "23:59:59.999999")]
    query = "SELECT CAST(t AS VARCHAR) AS t FROM {}"
    with qe.Session() as session:
        session.register("t", path)
        assert [(t,) for t in session.sql(query.format("t")).to_arrow()["t"].to_pylist()] == texts == duckdb_rows(query, path)
        assert session.sql("SELECT count(*) AS n FROM t WHERE t >= TIMESTAMP '9999-12-31'").to_arrow()["n"].to_pylist() == [2]


def test_a_date_that_does_not_fit(tmp_path):
    path = tmp_path / "t.parquet"
    ends = [-2**63 * 1000, (2**63 - 1) * 1000 + 999]
    write_raw(path, t=([bytes_of(value) for value in ends], pa.binary(12)))
    assert numbers(read(path)["t"]) == [-2**63, 2**63 - 1]
    for value in (raw(0, 2**31 - 1), raw(0, -2**31), bytes_of(ends[0] - 1), bytes_of(ends[1] + 1)):
        write_raw(path, t=([bytes_of(0), None, value], pa.binary(12)), i=([1, 2, 3], pa.int64()))
        with qe.Session() as session:
            session.register("t", path)
            with pytest.raises(ValueError, match=r'"t" has an INT96 timestamp outside of the range of its type timestamp\(us\), in file ".*t.parquet"'):
                session.sql("SELECT max(t) AS t FROM t").to_arrow()
            assert session.sql("SELECT sum(i) AS n FROM t").to_arrow()["n"].to_pylist() == [6]


def test_a_time_outside_of_its_day_counts_on(tmp_path):
    """Some old writers did not normalize them."""
    path = tmp_path / "t.parquet"
    nanos = [(-1, 0), (DAY, 0), (DAY + 5000, 0), (-DAY * 3, 3), (2**63 - 1, 0), (-1001, 0)]
    write_raw(path, t=([raw(value, DAY_OF_1970 + day) for value, day in nanos], pa.binary(12)))
    assert numbers(read(path)["t"]) == [(value + day * DAY) // 1000 for value, day in nanos]


def test_inside_nested_values(tmp_path):
    items = pa.array([bytes_of(value) for value in (1000, None, -3000, 4999)], pa.binary(12))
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
    values = [10 * DAY + 1000, 5 * DAY + 7000, None, 9 * DAY]
    table = pa.table({"t": pa.array([bytes_of(value) for value in values], pa.binary(12))})
    pq.write_table(table, path, use_dictionary=False, write_page_index=True)
    declare_int96(path)
    wrong = bytes_of(6 * DAY)
    edit_statistics(path, "t", lambda statistics, group: statistics.update({1: wrong, 2: wrong, 5: wrong, 6: wrong}))
    with qe.Session() as session:
        session.register("t", path)
        got = session.sql("SELECT min(t) AS low, max(t) AS high, count(t) AS n FROM t").to_arrow()
        assert (*numbers(got["low"]), *numbers(got["high"]), *got["n"].to_pylist()) == (5 * DAY // 1000 + 7, 10 * DAY // 1000 + 1, 3)
        for text, n in (("t > TIMESTAMP '1970-01-08'", 2), ("t < TIMESTAMP '1970-01-07'", 1), ("t = TIMESTAMP '1970-01-10'", 1), ("t IS NULL", 1)):
            assert session.sql(f"SELECT count(*) AS n FROM t WHERE {text}").to_arrow()["n"].to_pylist() == [n]


@pytest.mark.parametrize("encoding, values, error", [
    (0, raw(5) + raw(6)[:11], "truncated Parquet PLAIN values"),
    (5, b"\x80\x01\x04\x02\x02\x02\x00\x00\x00\x00\x00", "delta encoding requires integer storage"),
])
def test_damaged_pages(tmp_path, encoding, values, error):
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"t": pa.array([5, 6], pa.timestamp("ns"))}), path, use_deprecated_int96_timestamps=True)
    replace_pages(path, [[data_page([], [1, 1], values, 0, 1, encoding=encoding)]])
    with pytest.raises(ValueError, match=error):
        read(path)
