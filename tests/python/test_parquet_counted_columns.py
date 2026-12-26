"""A column that a query only counts is not read in the row groups whose statistics say that it has no NULL."""
import datetime
import decimal
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

pytestmark = pytest.mark.skipif(not os.environ.get("QUIXOTE_TEST_PARQUET"),
                                reason="Parquet-enabled package required")

N = 3000
GROUP = 1000  # Rows in each row group.
DAY = datetime.date(2000, 1, 1)
VALUES = {
    "text": (pa.string(), lambda i: f"text {i}"),
    "large": (pa.large_string(), lambda i: "" if i % 2 else f"text {i % 5}"),
    "bytes": (pa.binary(), lambda i: bytes([i % 256])),
    "tiny": (pa.int8(), lambda i: i % 100),
    "number": (pa.int64(), lambda i: i),
    "single": (pa.float32(), lambda i: i / 2),
    "double": (pa.float64(), lambda i: i / 2),
    "flag": (pa.bool_(), lambda i: i % 3 == 0),
    "price": (pa.decimal128(12, 2), lambda i: decimal.Decimal(i)),
    "wide": (pa.decimal128(30, 2), lambda i: decimal.Decimal(i)),
    "day": (pa.date32(), lambda i: DAY + datetime.timedelta(days=i)),
    "stamp": (pa.timestamp("us"), lambda i: datetime.datetime(2000, 1, 1) + datetime.timedelta(seconds=i)),
    "list": (pa.list_(pa.int32()), lambda i: [i] * (i % 3)),
}


def null(i):
    """None in the first row group, some in the second, and all of the third."""
    return i >= 2 * GROUP or (i >= GROUP and i % 4 == 0)


@pytest.fixture(params=["1.0", "2.0"])
def session(request, tmp_path):
    columns = {name: pa.array([None if null(i) else value(i) for i in range(N)], type_) for name, (type_, value) in VALUES.items()}
    table = pa.table({"i": pa.array(range(N), pa.int64()), **columns})
    pq.write_table(table, tmp_path / "t.parquet", row_group_size=GROUP, data_page_version=request.param, write_page_index=True, data_page_size=512)
    with make_runtime(cpu_threads=2) as rt, qe.Session(rt) as s:
        s.register("t", s.scan_parquet(tmp_path / "t.parquet"))
        yield s


CONDITIONS = {
    "true": lambda i: True,
    "i % 7 = 3": lambda i: i % 7 == 3,
    "i BETWEEN 900 AND 1100": lambda i: 900 <= i <= 1100,
    "i = 5 OR i = 1004": lambda i: i in (5, 1004),
}


@pytest.mark.parametrize("condition", CONDITIONS)
def test_counts_beside_other_aggregates(session, condition):
    rows = [i for i in range(N) if CONDITIONS[condition](i)]
    counts = ", ".join(f"count({name})" for name in VALUES)
    # One slice of the rows for each count, so that they do not all have the same number.
    result = pa.table(session.sql(f"SELECT i % 2, sum(i), {counts} FROM t WHERE {condition} GROUP BY 1 ORDER BY 1").collect())
    groups = [[i for i in rows if i % 2 == g] for g in (0, 1)]
    expected = [(g, sum(group), *[sum(not null(i) for i in group)] * len(VALUES)) for g, group in enumerate(groups) if group]
    assert list(zip(*(column.to_pylist() for column in result.columns), strict=True)) == expected
    total = pa.table(session.sql(f"SELECT sum(i), {counts} FROM t WHERE {condition}").collect())
    assert [column[0].as_py() for column in total.columns] == [sum(rows), *[sum(not null(i) for i in rows)] * len(VALUES)]


def test_the_same_column_in_other_places(session):
    """A column that anything else reads has its own values."""
    present = [i for i in range(N) if not null(i)]
    result = session.sql("SELECT count(text), max(text), count(number), sum(number), count(CASE WHEN tiny = 1 THEN day END), min(day) FROM t").collect()
    assert [column[0].as_py() for column in pa.table(result).columns] == [
        len(present), max(f"text {i}" for i in present), len(present), sum(present), sum(i % 100 == 1 for i in present), DAY]
    result = session.sql("SELECT count(number), sum(i) FROM t WHERE number > 990").collect()
    assert [column[0].as_py() for column in pa.table(result).columns] == [sum(i > 990 for i in present), sum(i for i in present if i > 990)]


def write_damaged(path, some_null=False, statistics=("s",)):
    """Two row groups with texts, of which the second one has a byte that is not UTF-8."""
    texts = [None if some_null and i % 9 == 0 else f"number {i}" for i in range(2000)]
    pq.write_table(pa.table({"i": range(2000), "s": texts}), path, row_group_size=1000, compression="none", use_dictionary=False,
                   write_statistics=list(statistics))
    data = bytearray(path.read_bytes())
    data[data.index(b"number 1501")] = 0xFF
    path.write_bytes(data)


def test_damage_in_a_counted_column(tmp_path):
    """It stays unnoticed only where the statistics say all that the query needs to know."""
    for some_null in (False, True):
        path = tmp_path / f"{some_null}.parquet"
        write_damaged(path, some_null)
        with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as s:
            s.register("t", s.scan_parquet(path))
            count = "SELECT sum(i), count(s) FROM t"
            if some_null:
                with pytest.raises(ValueError, match="UTF-8"):
                    s.sql(count).collect()
            else:
                assert pa.table(s.sql(count).collect()).to_pydict() == {"sum(i)": [1999000], "count(s)": [2000]}
            for reads in ("SELECT count(s), max(length(s)) FROM t", "SELECT s, count(s) FROM t GROUP BY s"):
                with pytest.raises(ValueError, match="UTF-8"):
                    s.sql(reads).collect()


def test_statistics_without_a_count_of_nulls(tmp_path):
    """Then nobody knows whether there is a NULL, and the scan reads the column."""
    path = tmp_path / "t.parquet"
    write_damaged(path, statistics=["i"])
    assert pq.ParquetFile(path).metadata.row_group(1).column(1).statistics is None
    with make_runtime(cpu_threads=1) as rt, qe.Session(rt) as s:
        s.register("t", s.scan_parquet(path))
        for query in ("SELECT count(s) FROM t", "SELECT sum(i), count(s) FROM t", "SELECT i % 2, count(s) FROM t GROUP BY 1"):
            with pytest.raises(ValueError, match="UTF-8"):
                s.sql(query).collect()
