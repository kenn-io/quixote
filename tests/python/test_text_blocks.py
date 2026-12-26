"""Numbers, dates and timestamps as text over blocks of rows, checked against the texts of Python."""
import datetime
import decimal
import os
import random

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import quixote as qe
from runtime_factory import make_runtime

D = decimal.Decimal
N = 1300  # Five blocks and a part of one.
RANDOM = random.Random(11)
INTEGERS = {f"{kind}{bits}": (getattr(pa, f"{name}{bits}")(), (-(2 ** (bits - 1)), 2 ** (bits - 1) - 1) if kind == "i" else (0, 2**bits - 1))
            for kind, name in (("i", "int"), ("u", "uint")) for bits in (8, 16, 32, 64)}
DECIMALS = [(4, 2), (9, 0), (9, 9), (15, 2), (18, 9), (18, 18), (19, 1), (25, 6), (38, 0), (38, 10), (38, 38)]
FIRST, LAST = datetime.datetime(1900, 1, 1), datetime.datetime(2100, 1, 1) - datetime.timedelta(microseconds=1)


def integer(k, least, greatest):
    """The ends of the type, every number of digits, and the numbers next to a power of ten."""
    value = [least, greatest, 0][k] if k < 3 else 10 ** (k // 6 % 20) + k % 3 - 1 if k % 2 else RANDOM.randrange(10 ** (k % 20 + 1))
    return max(least, min(greatest, value if k < 3 or k % 5 else -value))


def fraction(k, precision, scale):
    top = 10**precision - 1
    value = [top, 0, 1, 10**scale][k] if k < 4 else RANDOM.randrange(10 ** RANDOM.randrange(1, precision + 1))
    return D(min(value, top) * (-1) ** k).scaleb(-scale, decimal.Context(prec=60))


def moment(k):
    if k < 4:
        return [FIRST, LAST, datetime.datetime(2000, 2, 29, 23, 59, 59), datetime.datetime(1970, 1, 1)][k]
    # The second half has blocks with other centuries.
    year = [1, 999, 1899, 2100, 9999][k % 5] if k > N // 2 and k % 20 < 5 else RANDOM.randrange(1900, 2100)
    fraction = [0, 0, 500000, RANDOM.randrange(10**6), 10 * RANDOM.randrange(10**4)][k % 5]
    return datetime.datetime(year, RANDOM.randrange(1, 13), RANDOM.randrange(1, 29), RANDOM.randrange(24), RANDOM.randrange(60), RANDOM.randrange(60), fraction)


def some(values, null):
    return [None if null and k % null == 3 else value for k, value in enumerate(values)]


MOMENTS = [moment(k) for k in range(N)]
T = pa.table({"k": range(N)}
             | {name: pa.array(some([integer(k, *ends) for k in range(N)], 7 * (kind == pa.int32())), kind) for name, (kind, ends) in INTEGERS.items()}
             | {f"d{p}_{s}": pa.array(some([fraction(k, p, s) for k in range(N)], 6 * (s == 2)), pa.decimal128(p, s)) for p, s in DECIMALS}
             | {"b": some([k % 3 == 1 for k in range(N)], 5), "d": pa.array([m.date() for m in MOMENTS]), "dn": pa.array(some([m.date() for m in MOMENTS], 4)),
                "t": pa.array(MOMENTS, pa.timestamp("us")), "tn": pa.array(some(MOMENTS, 9), pa.timestamp("us")), "z": pa.array(MOMENTS, pa.timestamp("us")).cast(pa.timestamp("us", "UTC"))})
OTHERS = pa.table({"k": range(N), "e": T["d"].cast(pa.date64()), "s": pa.array([m.replace(microsecond=0) for m in MOMENTS], pa.timestamp("s")), "ms": pa.array([m.replace(microsecond=m.microsecond // 1000 * 1000) for m in MOMENTS], pa.timestamp("ms")),
                   "time": pa.array([m.time() for m in MOMENTS], pa.time64("us"))})


@pytest.fixture(scope="module", params=["table"] + (["parquet"] if os.environ.get("QUIXOTE_TEST_PARQUET") else []))
def session(request, tmp_path_factory):
    with make_runtime(cpu_threads=2) as runtime, qe.Session(runtime) as session:
        if request.param == "parquet":
            path = tmp_path_factory.mktemp("text") / "t.parquet"
            pq.write_table(T, path, row_group_size=500)
            session.register("t", str(path))
        else:
            session.register("t", pa.Table.from_batches(T.to_batches(max_chunksize=301)))
        session.register("o", pa.Table.from_batches(OTHERS.to_batches(max_chunksize=301)))
        yield session


def check(session, table, column, expression, expected):
    """Compares all rows, and those that a filter leaves."""
    values = (T if table == "t" else OTHERS)[column].to_pylist()
    for divisor in (1, 3, 50):
        got = pa.table(session.sql(f"SELECT k, {expression} AS x FROM {table} WHERE k % {divisor} = 0").collect()).sort_by("k")["x"].to_pylist()
        assert got == [None if v is None else expected(v) for v in values[::divisor]], (column, divisor)


def test_whole_numbers(session):
    for name in INTEGERS:
        check(session, "t", name, f"{name}::VARCHAR", str)
    check(session, "t", "b", "b::VARCHAR", lambda x: str(x).lower())


def test_decimals(session):
    for precision, scale in DECIMALS:
        # Python writes a small number with an exponent, and keeps the sign of a zero.
        check(session, "t", f"d{precision}_{scale}", f"d{precision}_{scale}::VARCHAR", lambda x: format(x if x else abs(x), "f"))


def iso(m, zone=""):
    text = m.isoformat(sep=" ") if isinstance(m, datetime.datetime) else m.isoformat()
    return (text.rstrip("0") if "." in text else text) + zone


def test_dates_and_times(session):
    for name in ("d", "dn", "t", "tn"):
        check(session, "t", name, f"{name}::VARCHAR", iso)
    check(session, "t", "z", "z::VARCHAR", lambda x: iso(x.replace(tzinfo=None), "+00"))
    for name in ("e", "s", "ms", "time"):
        check(session, "o", name, f"{name}::VARCHAR", iso)


def test_nanoseconds():
    nanos = [0, 1, 10, 120, 123456789, 123456780, 100000000, 999999999, 5 * 10**9 + 1, 86400 * 10**9 - 1] + [RANDOM.randrange(86400 * 10**9) for _ in range(300)]
    texts = [str(datetime.timedelta(seconds=n // 10**9)).zfill(8) + f".{n % 10**9:09}".rstrip("0").rstrip(".") for n in nanos]
    table = pa.table({"t": pa.array([n - 86400 * 10**9 for n in nanos], pa.timestamp("ns")), "time": pa.array(nanos, pa.time64("ns"))})
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        got = pa.table(session.sql("SELECT t::VARCHAR AS t, time::VARCHAR AS time, strftime(t, '%H:%M:%S.%n') AS f FROM t").collect())
    assert got["time"].to_pylist() == texts
    assert got["t"].to_pylist() == ["1969-12-31 " + text for text in texts]
    assert got["f"].to_pylist() == [text[:8] + f".{n % 10**9:09}" for text, n in zip(texts, nanos)]


def test_time_formats(session):
    fields = {"%a": "%a", "%A": "%A", "%w": "%w", "%u": "%u", "%d": "%d", "%b": "%b", "%h": "%b", "%B": "%B", "%m": "%m", "%y": "%y", "%H": "%H", "%I": "%I", "%p": "%p", "%M": "%M", "%S": "%S", "%f": "%f",
              "%j": "%j", "%U": "%U", "%W": "%W", "%V": "%V", "%X": "%H:%M:%S", "%%": "%%"}
    unpadded = ["%d", "%m", "%y", "%H", "%I", "%M", "%S", "%j"]
    year = lambda m: f"{m.year:04}"
    iso_year = lambda m: f"{m.isocalendar().year:04}"
    for column in ("d", "tn"):
        at = lambda m: m if isinstance(m, datetime.datetime) else datetime.datetime.combine(m, datetime.time())
        # On Windows, strftime() of older Pythons refuses %y for years before 1900.
        text = lambda m, form: at(m).strftime(form.replace("%y", f"{m.year % 100:02}"))
        together = " ".join(fields)
        check(session, "t", column, f"strftime({column}, '{together}')", lambda m: text(m, " ".join(fields.values())))
        check(session, "t", column, f"strftime({column}, '%Y-%m')", lambda m: f"{year(m)}-{m.month:02}")
        check(session, "t", column, f"strftime({column}, '%G, week %V%z%Z')", lambda m: f"{iso_year(m)}, week {m.isocalendar().week:02}+00")
        check(session, "t", column, f"strftime({column}, '%g %n %x %c')", lambda m: f"{at(m).microsecond // 1000:03} {at(m).microsecond * 1000:09} {iso(m)[:10]} {at(m).replace(microsecond=0)}")
        # Python has no such fields on every system.
        check(session, "t", column, f"strftime({column}, '{' '.join(unpadded).replace('%', '%-')}')", lambda m: " ".join(str(int(text(m, field))) for field in unpadded))
        # Far longer than what is reserved for a block of rows, and with fields that may leave no text.
        check(session, "t", column, f"strftime({column}, '%d{'%Z' * 3000}{'long ' * 300}%m')", lambda m: f"{m.day:02}{'long ' * 300}{m.month:02}")
    check(session, "t", "z", "strftime(z, '%Z%z')", lambda m: "UTC+00")


def test_short_texts_need_little_memory():
    """The storage grows with the texts, and not with the longest that a DOUBLE could have."""
    table = pa.table({"x": [float(k % 1000) for k in range(512)]})
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        rows = session.sql("SELECT max(length(x::VARCHAR)) AS n, count(DISTINCT x::VARCHAR) AS c FROM t").to_arrow(memory_limit="256 KiB")
        assert rows.to_pylist() == [{"n": 5, "c": 512}]
        assert session.sql("SELECT max(length(x::VARCHAR)) AS n FROM t").to_arrow(memory_limit="40 KiB")["n"].to_pylist() == [5]


def test_nulls_need_no_storage_for_texts():
    with make_runtime(cpu_threads=1) as runtime, qe.Session(runtime) as session:
        session.register("t", pa.table({"x": pa.array([None] * 300, pa.int64()), "d": pa.array([None] * 300, pa.date32())}))
        for column in "xd":
            assert session.sql(f"SELECT count({column}::VARCHAR) AS n FROM t").to_arrow(memory_limit="10 KiB")["n"].to_pylist() == [0]


def test_a_long_time_format_fits_a_tight_limit():
    """The fields leave no text, so the room for them must not count for all rows at once."""
    table = pa.table({"d": pa.array(range(1000), pa.int32()).cast(pa.date32())})
    with make_runtime(cpu_threads=1, memory_limit=4 << 20) as runtime, qe.Session(runtime) as session:
        session.register("t", table)
        got = pa.table(session.sql(f"SELECT count(*) AS n FROM t WHERE strftime(d, '{'%Z' * 4096}') = ''").collect())
    assert got["n"].to_pylist() == [1000]
